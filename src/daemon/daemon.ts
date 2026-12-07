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
  type AccountCredentials,
  type MessageItem,
  type SendMessageReq,
} from "../protocol/types.ts";
import {
  ensureStateDirSync,
  loadAccountsSync,
  removeAccountAtomic,
  setDefaultAccountAtomic,
} from "../store/credentials.ts";
import {
  WxclawStore,
  type AccountStats,
  type CircuitBreakerState,
  type MessageRecord,
  type PeerPublicStatus,
  type PushTokenPublic,
  type PushTokenScope,
  type SendPriority,
} from "../store/db.ts";
import { processInboundMessage } from "./inbound.ts";
import { PushHttpServer, type PushHttpStatus } from "./push-http.ts";
import {
  CircuitBreakerOpenError,
  OutboundGuard,
  RateLimitError,
  type RateLimitSnapshot,
} from "./rate-limiter.ts";

export type AccountState = "running" | "session_expired" | "risk_control_tripped" | "stopping";
export type DaemonState =
  | "awaiting_login"
  | "running"
  | "session_expired"
  | "risk_control_tripped"
  | "stopping";

export interface AccountStatusPayload {
  alias: string;
  ilink_bot_id: string;
  owner_user_id: string | null;
  is_default: boolean;
  state: AccountState;
  api_base_url: string;
  session_expired_at_ms: number | null;
  circuit_breaker: CircuitBreakerState;
  rate_limit: RateLimitSnapshot;
  peers: PeerPublicStatus[];
  stats: AccountStats;
  last_poll_at_ms: number | null;
  last_poll_error: string | null;
}

export interface DaemonStatusPayload {
  ok: boolean;
  state: DaemonState;
  pid: number;
  started_at_ms: number;
  uptime_sec: number;
  bound: boolean;
  accounts_count: number;
  default_account: string | null;
  accounts: AccountStatusPayload[];
  /** Convenience fields for single-account / default-account / filtered consumers */
  ilink_bot_id: string | null;
  owner_user_id: string | null;
  api_base_url: string | null;
  session_expired_at_ms: number | null;
  circuit_breaker: CircuitBreakerState;
  rate_limit: RateLimitSnapshot;
  peers: PeerPublicStatus[];
  stats: AccountStats;
  last_poll_at_ms: number | null;
  last_poll_error: string | null;
  push_http: PushHttpStatus;
}

export interface SendRequestPayload {
  account?: string;
  to?: string;
  text?: string;
  files?: string[];
  agent?: string;
  wait?: boolean;
  no_wait?: boolean;
  priority?: SendPriority;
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
  account?: string;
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

function generateClientId(alias: string): string {
  return `wxclaw-${alias}-${Date.now()}-${crypto.randomBytes(6).toString("hex")}`;
}

class AccountWorker {
  credentials: AccountCredentials;
  readonly guard: OutboundGuard;
  pollState: "running" | "session_expired" | "stopping" = "running";
  lastPollAtMs: number | null = null;
  lastPollError: string | null = null;
  sessionExpiredAtMs: number | null = null;

  private readonly config: WxclawConfig;
  private readonly store: WxclawStore;
  private readonly onInbound: (msg: MessageRecord) => void;
  private readonly logFn: (level: "info" | "warn" | "error", msg: string) => void;
  private pollAbort: AbortController | null = null;
  private pollLoopPromise: Promise<void> | null = null;

  constructor(params: {
    credentials: AccountCredentials;
    config: WxclawConfig;
    store: WxclawStore;
    onInbound: (msg: MessageRecord) => void;
    log: (level: "info" | "warn" | "error", msg: string) => void;
  }) {
    this.credentials = params.credentials;
    this.config = params.config;
    this.store = params.store;
    this.onInbound = params.onInbound;
    this.logFn = params.log;
    this.guard = new OutboundGuard({
      accountAlias: params.credentials.alias,
      store: params.store,
      maxPerWindow: params.config.rateLimitMax,
      urgentReserve: params.config.rateLimitUrgentReserve,
      windowMs: params.config.rateLimitWindowMs,
      minIntervalMs: params.config.minSendIntervalMs,
    });
  }

  get alias(): string {
    return this.credentials.alias;
  }

  getEffectiveState(): AccountState {
    if (this.pollState === "stopping") return "stopping";
    if (this.guard.getCircuitBreaker().tripped) return "risk_control_tripped";
    return this.pollState;
  }

  getStatus(nowMs = Date.now()): AccountStatusPayload {
    return {
      alias: this.credentials.alias,
      ilink_bot_id: this.credentials.ilink_bot_id,
      owner_user_id: this.credentials.ilink_user_id || null,
      is_default: this.credentials.is_default,
      state: this.getEffectiveState(),
      api_base_url: this.credentials.baseurl,
      session_expired_at_ms: this.sessionExpiredAtMs,
      circuit_breaker: this.guard.getCircuitBreaker(),
      rate_limit: this.guard.getRateLimitSnapshot(nowMs),
      peers: this.store.listPublicPeers(this.config.activeWindowMs, {
        account: this.credentials.alias,
        nowMs,
      }),
      stats: this.store.getStats(this.credentials.alias),
      last_poll_at_ms: this.lastPollAtMs,
      last_poll_error: this.lastPollError,
    };
  }

  start(): void {
    if (this.credentials.ilink_user_id) {
      this.store.upsertOwnerPeer(this.alias, this.credentials.ilink_user_id);
    }
    this.pollState = "running";
    this.sessionExpiredAtMs = null;
    this.lastPollError = null;
    const abort = new AbortController();
    this.pollAbort = abort;
    this.pollLoopPromise = this.runPollLoop(abort.signal);
    this.logFn("info", `[${this.alias}] Poller started for bot=${this.credentials.ilink_bot_id}`);
  }

  async stop(opts: { sendNotifyStop: boolean }): Promise<void> {
    this.pollState = "stopping";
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

    if (opts.sendNotifyStop) {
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
    this.logFn("info", `[${this.alias}] Poller stopped`);
  }

  private async runPollLoop(signal: AbortSignal): Promise<void> {
    const creds = this.credentials;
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
        this.logFn(
          "warn",
          `[${this.alias}] notifyStart warning: ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    }

    let currentTimeoutMs = this.config.pollTimeoutMs;
    let consecutiveFailures = 0;

    while (!signal.aborted && this.pollState === "running") {
      try {
        const buf = this.store.getUpdatesBuf(this.alias);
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
          this.logFn(
            "error",
            `[${this.alias}] ${this.lastPollError}. Pausing getUpdates until 'wxclaw login --account ${this.alias}'.`,
          );
          break;
        }

        if ((resp.ret && resp.ret !== 0) || (resp.errcode && resp.errcode !== 0)) {
          consecutiveFailures += 1;
          this.lastPollError = `getUpdates error ret=${resp.ret ?? 0} errcode=${resp.errcode ?? 0} errmsg=${resp.errmsg ?? ""}`;
          this.logFn("warn", `[${this.alias}] ${this.lastPollError}`);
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
          this.store.setUpdatesBuf(this.alias, resp.get_updates_buf);
        }

        if (Array.isArray(resp.msgs) && resp.msgs.length > 0) {
          for (const rawMsg of resp.msgs) {
            if (signal.aborted) break;
            try {
              const saved = await processInboundMessage({
                accountAlias: this.alias,
                ilinkBotId: creds.ilink_bot_id,
                msg: rawMsg,
                config: this.config,
                store: this.store,
                abortSignal: signal,
                log: this.logFn,
              });
              if (saved) {
                this.onInbound(saved);
              }
            } catch (err) {
              this.logFn(
                "error",
                `[${this.alias}] Failed processing inbound message: ${err instanceof Error ? err.message : String(err)}`,
              );
            }
          }
        }
      } catch (err) {
        if (signal.aborted) break;
        consecutiveFailures += 1;
        this.lastPollError = err instanceof Error ? err.message : String(err);
        this.logFn("warn", `[${this.alias}] getUpdates exception: ${this.lastPollError}`);
        const backoffMs = Math.min(30_000, 1_000 * 2 ** Math.min(consecutiveFailures, 5));
        await sleepAbortable(backoffMs, signal);
      }
    }
  }
}

export class WxclawDaemon {
  readonly config: WxclawConfig;
  readonly store: WxclawStore;
  readonly pushHttp: PushHttpServer;

  private server: ReturnType<typeof Bun.serve> | null = null;
  private workers = new Map<string, AccountWorker>();
  private stopping = false;
  private startedAtMs = Date.now();
  private watchSubscribers = new Set<{ account?: string; cb: (msg: MessageRecord) => void }>();
  private readonly logFn: (level: "info" | "warn" | "error", msg: string) => void;

  constructor(
    config: WxclawConfig,
    opts?: { log?: (level: "info" | "warn" | "error", msg: string) => void },
  ) {
    this.config = config;
    ensureStateDirSync(config.stateDir);
    this.store = new WxclawStore(config.dbPath);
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
    this.pushHttp = new PushHttpServer({
      config: this.config,
      store: this.store,
      handleSend: (req) => this.handleSend(req),
      log: this.logFn,
    });
  }

  private getDefaultWorker(): AccountWorker | null {
    for (const w of this.workers.values()) {
      if (w.credentials.is_default) return w;
    }
    const first = this.workers.values().next();
    return first.done ? null : first.value;
  }

  getEffectiveState(accountFilter?: string): DaemonState {
    if (this.stopping) return "stopping";
    if (accountFilter) {
      const w = this.workers.get(accountFilter);
      return w ? w.getEffectiveState() : "awaiting_login";
    }
    if (this.workers.size === 0) return "awaiting_login";

    const states = [...this.workers.values()].map((w) => w.getEffectiveState());
    if (states.some((s) => s === "running")) return "running";
    if (states.some((s) => s === "risk_control_tripped")) return "risk_control_tripped";
    if (states.some((s) => s === "session_expired")) return "session_expired";
    return "awaiting_login";
  }

  listAccountStatuses(nowMs = Date.now()): AccountStatusPayload[] {
    return [...this.workers.values()]
      .sort((a, b) => {
        if (a.credentials.is_default !== b.credentials.is_default) {
          return a.credentials.is_default ? -1 : 1;
        }
        return a.alias.localeCompare(b.alias);
      })
      .map((w) => w.getStatus(nowMs));
  }

  getStatus(accountFilter?: string): DaemonStatusPayload {
    const now = Date.now();
    const allAccounts = this.listAccountStatuses(now);
    const filteredAccounts = accountFilter
      ? allAccounts.filter((a) => a.alias === accountFilter)
      : allAccounts;
    const defaultWorker = this.getDefaultWorker();
    const focus = accountFilter
      ? filteredAccounts[0] ?? null
      : (allAccounts.find((a) => a.is_default) ?? allAccounts[0] ?? null);

    const normalLimit = Math.max(0, this.config.rateLimitMax - this.config.rateLimitUrgentReserve);
    const emptyRateLimit: RateLimitSnapshot = {
      used: 0,
      limit: this.config.rateLimitMax,
      remaining: this.config.rateLimitMax,
      urgent_reserve: this.config.rateLimitUrgentReserve,
      normal_limit: normalLimit,
      normal_remaining: normalLimit,
      urgent_remaining: this.config.rateLimitMax,
      window_sec: Math.floor(this.config.rateLimitWindowMs / 1000),
      next_slot_in_sec: 0,
    };

    return {
      ok: true,
      state: this.getEffectiveState(accountFilter),
      pid: process.pid,
      started_at_ms: this.startedAtMs,
      uptime_sec: Math.floor((now - this.startedAtMs) / 1000),
      bound: filteredAccounts.length > 0,
      accounts_count: allAccounts.length,
      default_account: defaultWorker?.alias ?? null,
      accounts: filteredAccounts,
      ilink_bot_id: focus?.ilink_bot_id ?? null,
      owner_user_id: focus?.owner_user_id ?? null,
      api_base_url: focus?.api_base_url ?? null,
      session_expired_at_ms: focus?.session_expired_at_ms ?? null,
      circuit_breaker: focus?.circuit_breaker ?? { tripped: false },
      rate_limit: focus?.rate_limit ?? emptyRateLimit,
      peers: accountFilter
        ? (focus?.peers ?? [])
        : this.store.listPublicPeers(this.config.activeWindowMs, { nowMs: now }),
      stats: accountFilter ? this.store.getStats(accountFilter) : this.store.getStats(),
      last_poll_at_ms: focus?.last_poll_at_ms ?? null,
      last_poll_error: focus?.last_poll_error ?? null,
      push_http: this.pushHttp.getStatus(),
    };
  }

  async start(): Promise<void> {
    this.stopping = false;
    this.startedAtMs = Date.now();
    ensureStateDirSync(this.config.stateDir);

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

    try {
      this.pushHttp.start();
    } catch (err) {
      this.server.stop(true);
      this.server = null;
      if (fs.existsSync(this.config.socketPath)) {
        try {
          fs.unlinkSync(this.config.socketPath);
        } catch {
          // Ignore
        }
      }
      throw err;
    }

    this.logFn("info", `wxclaw daemon listening on ${this.config.socketPath}`);
    await this.reloadCredentials();
  }

  async stop(): Promise<void> {
    this.stopping = true;
    this.pushHttp.stop();
    await Promise.all([...this.workers.values()].map((w) => w.stop({ sendNotifyStop: true })));
    this.workers.clear();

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

  /**
   * Reconcile running account pollers with accounts.json (auto-migrating legacy credentials.json).
   * Untouched healthy workers keep polling seamlessly without interruption!
   */
  async reloadCredentials(): Promise<{
    bound: boolean;
    state: DaemonState;
    accounts_count: number;
    default_account: string | null;
  }> {
    const accounts = loadAccountsSync(this.config.accountsPath, this.config.credentialsPath);
    const desiredMap = new Map<string, AccountCredentials>();
    for (const acc of accounts) {
      desiredMap.set(acc.alias, acc);
    }

    // 1. Stop and remove workers no longer present in accounts.json
    for (const [alias, worker] of [...this.workers.entries()]) {
      if (!desiredMap.has(alias)) {
        this.workers.delete(alias);
        await worker.stop({ sendNotifyStop: true });
      }
    }

    // 2. Start new workers or restart workers whose credentials changed / were re-authed
    for (const [alias, creds] of desiredMap.entries()) {
      const existing = this.workers.get(alias);
      if (existing) {
        const credsChanged =
          existing.credentials.bot_token !== creds.bot_token ||
          existing.credentials.baseurl !== creds.baseurl ||
          existing.credentials.ilink_bot_id !== creds.ilink_bot_id ||
          existing.credentials.saved_at_ms !== creds.saved_at_ms;

        if (!credsChanged && existing.pollState === "running") {
          // Only update metadata (e.g. is_default, ilink_user_id) without restarting poller
          existing.credentials = creds;
          continue;
        }

        await existing.stop({ sendNotifyStop: false });
        this.workers.delete(alias);
      }

      const worker = new AccountWorker({
        credentials: creds,
        config: this.config,
        store: this.store,
        onInbound: (msg) => this.emitWatchEvent(msg),
        log: this.logFn,
      });
      this.workers.set(alias, worker);
      worker.start();
    }

    if (this.workers.size === 0) {
      this.logFn("info", "No bound accounts found; daemon running in awaiting_login state");
    }

    return {
      bound: this.workers.size > 0,
      state: this.getEffectiveState(),
      accounts_count: this.workers.size,
      default_account: this.getDefaultWorker()?.alias ?? null,
    };
  }

  private emitWatchEvent(msg: MessageRecord): void {
    for (const sub of this.watchSubscribers) {
      if (sub.account && sub.account !== msg.account) continue;
      try {
        sub.cb(msg);
      } catch {
        // Ignore closed subscriber
      }
    }
  }

  // ---- Multi-Account Smart Routing for Outbound Send ----

  private checkPeerWindow(
    accountAlias: string,
    peerId: string,
    nowMs: number,
  ): { hasToken: boolean; active: boolean; contextToken: string | null; windowRemainingSec: number } {
    const peer = this.store.getPeer(accountAlias, peerId);
    if (!peer || !peer.latest_context_token) {
      return { hasToken: false, active: false, contextToken: null, windowRemainingSec: 0 };
    }
    const elapsed = peer.last_inbound_at_ms != null ? Math.max(0, nowMs - peer.last_inbound_at_ms) : Infinity;
    const remainingMs = Math.max(0, this.config.activeWindowMs - elapsed);
    return {
      hasToken: true,
      active: remainingMs > 0,
      contextToken: peer.latest_context_token,
      windowRemainingSec: Math.floor(remainingMs / 1000),
    };
  }

  private resolveTargetAccountAndPeer(params: {
    explicitAccount?: string;
    explicitTo?: string;
  }): { worker: AccountWorker; peerId: string; contextToken: string; windowRemainingSec: number } {
    const now = Date.now();
    const explicitAccount = params.explicitAccount?.trim();
    const explicitTo = params.explicitTo?.trim();

    if (this.workers.size === 0) {
      throw Object.assign(
        new Error("Daemon is awaiting WeChat login. Run 'wxclaw login' to bind an account."),
        { errorCode: "awaiting_login", httpStatus: 503 },
      );
    }

    let worker: AccountWorker | null = null;

    if (explicitAccount) {
      worker = this.workers.get(explicitAccount) ?? null;
      if (!worker) {
        throw Object.assign(
          new Error(
            `Account '${explicitAccount}' is not bound. Bound accounts: ${[...this.workers.keys()].join(", ")}`,
          ),
          { errorCode: "account_not_found", httpStatus: 404 },
        );
      }
    } else if (this.workers.size === 1) {
      worker = this.workers.values().next().value ?? null;
    } else if (explicitTo) {
      // Multi-account + explicit --to + no --account:
      // 1. Find all bound accounts with an ACTIVE (non-expired) context_token for `explicitTo`
      const activeMatches: AccountWorker[] = [];
      const expiredMatches: AccountWorker[] = [];
      for (const w of this.workers.values()) {
        const win = this.checkPeerWindow(w.alias, explicitTo, now);
        if (win.active) {
          activeMatches.push(w);
        } else if (win.hasToken) {
          expiredMatches.push(w);
        }
      }

      if (activeMatches.length === 1) {
        worker = activeMatches[0];
      } else if (activeMatches.length > 1) {
        const def = this.getDefaultWorker();
        if (def && activeMatches.some((w) => w.alias === def.alias)) {
          worker = def;
        } else {
          throw Object.assign(
            new Error(
              `Multiple accounts can reach peer '${explicitTo}' (${activeMatches.map((w) => w.alias).join(", ")}) and the default account does not have an active context_token for this peer. Specify --account <alias>.`,
            ),
            { errorCode: "ambiguous_account", httpStatus: 400 },
          );
        }
      } else if (expiredMatches.length === 1) {
        worker = expiredMatches[0];
      } else {
        worker = this.getDefaultWorker();
      }
    } else {
      // Multi-account + no --account + no --to:
      // Prefer default account if it has an unambiguous peer; otherwise check if only 1 active peer exists globally
      const def = this.getDefaultWorker();
      const defActivePeers = def
        ? this.store
            .listPublicPeers(this.config.activeWindowMs, { account: def.alias, nowMs: now })
            .filter((p) => p.window_active)
        : [];

      if (def && defActivePeers.length === 1) {
        worker = def;
      } else {
        const allActivePeers = this.store
          .listPublicPeers(this.config.activeWindowMs, { nowMs: now })
          .filter((p) => p.window_active && this.workers.has(p.account));
        if (allActivePeers.length === 1) {
          worker = this.workers.get(allActivePeers[0].account) ?? def;
        } else {
          worker = def;
        }
      }
    }

    if (!worker) {
      throw Object.assign(new Error("No bound WeChat account available."), {
        errorCode: "awaiting_login",
        httpStatus: 503,
      });
    }

    if (worker.pollState === "session_expired") {
      throw Object.assign(
        new Error(
          `Account '${worker.alias}' session expired (errcode -14). Run 'wxclaw login --account ${worker.alias}' to re-bind.`,
        ),
        { errorCode: "session_expired", httpStatus: 503 },
      );
    }

    // Resolve target peer within the chosen account
    const accountPeers = this.store.listRawPeers(worker.alias);
    let targetPeer = explicitTo
      ? (accountPeers.find((p) => p.peer_id === explicitTo) ?? null)
      : null;

    if (!explicitTo) {
      const peersWithToken = accountPeers.filter((p) => Boolean(p.latest_context_token));
      if (peersWithToken.length === 1) {
        targetPeer = peersWithToken[0];
      } else if (accountPeers.length === 1) {
        targetPeer = accountPeers[0];
      } else if (accountPeers.length === 0) {
        throw Object.assign(
          new Error(
            `No known peer for account '${worker.alias}'. Send a message to this ClawBot first to open the 24h reply window.`,
          ),
          { errorCode: "no_peer_bound", httpStatus: 400 },
        );
      } else {
        throw Object.assign(
          new Error(
            `Multiple peers exist on account '${worker.alias}' (${accountPeers.map((p) => p.peer_id).join(", ")}); specify --to <peer_id>.`,
          ),
          { errorCode: "ambiguous_peer", httpStatus: 400 },
        );
      }
    }

    if (!targetPeer || !targetPeer.latest_context_token) {
      throw Object.assign(
        new Error(
          `No context_token available for peer=${explicitTo ?? targetPeer?.peer_id ?? "unknown"} on account '${worker.alias}'. The user must send a message to this ClawBot first.`,
        ),
        { errorCode: "no_context_token", httpStatus: 400 },
      );
    }

    const elapsed =
      targetPeer.last_inbound_at_ms != null ? Math.max(0, now - targetPeer.last_inbound_at_ms) : Infinity;
    const remainingMs = Math.max(0, this.config.activeWindowMs - elapsed);
    if (remainingMs <= 0) {
      throw Object.assign(
        new Error(
          `24h active reply window expired for peer=${targetPeer.peer_id} on account '${worker.alias}'. Ask the user to send any message to refresh the window.`,
        ),
        { errorCode: "window_expired", httpStatus: 400 },
      );
    }

    return {
      worker,
      peerId: targetPeer.peer_id,
      contextToken: targetPeer.latest_context_token,
      windowRemainingSec: Math.floor(remainingMs / 1000),
    };
  }

  async handleSend(req: SendRequestPayload): Promise<{ status: number; body: SendResponsePayload }> {
    const agentName = req.agent?.trim() || "unknown";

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

    // Validate files upfront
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

    let resolved: {
      worker: AccountWorker;
      peerId: string;
      contextToken: string;
      windowRemainingSec: number;
    };
    try {
      resolved = this.resolveTargetAccountAndPeer({
        explicitAccount: req.account,
        explicitTo: req.to,
      });
    } catch (err) {
      const code = (err as { errorCode?: string })?.errorCode ?? "send_failed";
      const httpStatus = (err as { httpStatus?: number })?.httpStatus ?? 400;
      return {
        status: httpStatus,
        body: {
          ok: false,
          error_code: code,
          error: err instanceof Error ? err.message : String(err),
        },
      };
    }

    const { worker } = resolved;
    const totalItems = textChunks.length + filePaths.length;
    const creds = worker.credentials;
    const apiBaseUrl = creds.baseurl || this.config.apiBaseUrl;
    const priority: SendPriority = req.priority === "urgent" ? "urgent" : "normal";
    const shouldWait = Boolean(req.wait) && !req.no_wait;

    try {
      while (true) {
        const outcome = await worker.guard.enqueue<
          { kind: "wait"; waitMs: number } | { kind: "done"; response: { status: number; body: SendResponsePayload } }
        >(
          async () => {
            // 1. Per-account circuit breaker check
            worker.guard.assertCircuitClosed();

            // 2. Re-check peer window inside mutex (in case token updated or expired)
            const target = this.resolveTargetAccountAndPeer({
              explicitAccount: worker.alias,
              explicitTo: resolved.peerId,
            });

            // 3. Per-account priority-aware sliding-window rate limit check
            const cap = worker.guard.checkCapacity(totalItems, { priority });
            if (!cap.ok) {
              if (!shouldWait) {
                throw new RateLimitError(
                  worker.alias,
                  cap.retryAfterSec,
                  cap.used,
                  cap.limit,
                  Math.floor(this.config.rateLimitWindowMs / 1000),
                  priority,
                  this.config.rateLimitMax,
                );
              }
              // Release the mutex while waiting so urgent sends are never blocked behind a sleeping normal send
              return { kind: "wait", waitMs: cap.waitMs };
            }

            const itemsSent: SentItemResult[] = [];

            // 4. Send TEXT chunks first (1 item per sendmessage request)
            for (const chunk of textChunks) {
              await worker.guard.waitMinInterval();
              const clientId = generateClientId(worker.alias);
              const item: MessageItem = {
                type: MessageItemType.TEXT,
                text_item: { text: chunk },
              };

              const result = await this.dispatchSingleItem({
                worker,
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
                  kind: "done",
                  response: {
                    status: result.httpStatus,
                    body: {
                      ok: false,
                      error_code: result.errorCode,
                      error: result.error,
                      account: worker.alias,
                      peer_id: target.peerId,
                      delivery_status: result.deliveryStatus,
                      window_remaining_sec: target.windowRemainingSec,
                      items_sent: itemsSent,
                    },
                  },
                };
              }

              itemsSent.push({
                type: "text",
                client_id: clientId,
                server_message_id: result.serverMessageId,
              });
            }

            // 5. Upload & send each FILE as its own separate sendmessage request
            for (const fp of filePaths) {
              await worker.guard.waitMinInterval();
              const uploaded = await uploadFileToCdn({
                apiBaseUrl,
                cdnBaseUrl: this.config.cdnBaseUrl,
                token: creds.bot_token,
                toUserId: target.peerId,
                filePath: fp,
                maxBytes: this.config.outboundHardMaxBytes,
                routeTag: this.config.routeTag,
              });

              const clientId = generateClientId(worker.alias);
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
                worker,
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
                  kind: "done",
                  response: {
                    status: result.httpStatus,
                    body: {
                      ok: false,
                      error_code: result.errorCode,
                      error: result.error,
                      account: worker.alias,
                      peer_id: target.peerId,
                      delivery_status: result.deliveryStatus,
                      window_remaining_sec: target.windowRemainingSec,
                      items_sent: itemsSent,
                    },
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
              kind: "done",
              response: {
                status: 200,
                body: {
                  ok: true,
                  account: worker.alias,
                  peer_id: target.peerId,
                  delivery_status: "delivered",
                  window_remaining_sec: target.windowRemainingSec,
                  server_message_id: lastSent?.server_message_id,
                  items_sent: itemsSent,
                },
              },
            };
          },
          { priority },
        );

        if (outcome.kind === "wait") {
          await new Promise((r) => setTimeout(r, outcome.waitMs));
          continue;
        }
        return outcome.response;
      }
    } catch (err) {
      if (err instanceof CircuitBreakerOpenError) {
        return {
          status: 503,
          body: {
            ok: false,
            account: err.accountAlias,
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
            account: err.accountAlias,
            error_code: "rate_limited",
            delivery_status: "rate_limited",
            retry_after_sec: err.retryAfterSec,
            error: err.message,
          },
        };
      }
      const code = (err as { errorCode?: string })?.errorCode ?? "send_failed";
      const httpStatus = (err as { httpStatus?: number })?.httpStatus ?? 500;
      return {
        status: httpStatus,
        body: {
          ok: false,
          account: worker.alias,
          error_code: code,
          error: err instanceof Error ? err.message : String(err),
        },
      };
    }
  }

  private async dispatchSingleItem(params: {
    worker: AccountWorker;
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
    const { worker } = params;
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
      worker.pollState = "session_expired";
      worker.sessionExpiredAtMs = Date.now();
      this.store.insertDeliveryLog({
        account_alias: worker.alias,
        ilink_bot_id: worker.credentials.ilink_bot_id,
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
        error: `Account '${worker.alias}' session expired (ret=${ret || errcode}). Re-login with 'wxclaw login --account ${worker.alias}'.`,
      };
    }

    if (ret !== 0 || errcode !== 0) {
      this.store.insertDeliveryLog({
        account_alias: worker.alias,
        ilink_bot_id: worker.credentials.ilink_bot_id,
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
        error: `[${worker.alias}] sendMessage rejected by upstream: ret=${ret} errcode=${errcode} errmsg=${resp.errmsg ?? "(none)"}`,
      };
    }

    // CRITICAL: Silent Risk-Control Detection (per-account circuit breaker, ZERO retries!)
    const serverMessageId = resp.message_id != null ? String(resp.message_id).trim() : "";
    if (!serverMessageId) {
      const reason = `sendMessage returned ret=0 without message_id on account '${worker.alias}' (silent risk-control drop suspected; agent=${params.agentName}, peer=${params.peerId})`;
      worker.guard.tripCircuitBreaker({
        reason,
        agent: params.agentName,
        peer: params.peerId,
      });
      this.store.insertDeliveryLog({
        account_alias: worker.alias,
        ilink_bot_id: worker.credentials.ilink_bot_id,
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
      this.logFn("error", `[${worker.alias}] CIRCUIT BREAKER TRIPPED: ${reason}`);
      return {
        ok: false,
        httpStatus: 503,
        errorCode: "risk_control_tripped",
        deliveryStatus: "silent_drop_suspected",
        error: `${reason}. Circuit breaker is now OPEN for account '${worker.alias}'; DO NOT retry. Wait for cooldown and run 'wxclaw circuit-reset --account ${worker.alias}'.`,
      };
    }

    const now = Date.now();
    this.store.insertDeliveryLog({
      account_alias: worker.alias,
      ilink_bot_id: worker.credentials.ilink_bot_id,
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
      account_alias: worker.alias,
      ilink_bot_id: worker.credentials.ilink_bot_id,
      server_msg_id: serverMessageId,
      client_id: params.clientId,
      direction: "outbound",
      peer_id: params.peerId,
      msg_type: params.itemTypeLabel,
      text: params.textForRecord,
      created_at_ms: now,
    });
    this.store.markPeerOutbound(worker.alias, params.peerId, now);

    return { ok: true, serverMessageId };
  }

  // ---- Unix Socket HTTP Router ----

  private async handleHttpRequest(req: Request): Promise<Response> {
    const url = new URL(req.url, "http://wxclaw.local");
    const pathname = url.pathname;

    try {
      if (req.method === "GET" && pathname === "/v1/status") {
        const account = url.searchParams.get("account")?.trim() || undefined;
        if (account && !this.workers.has(account)) {
          return jsonResponse(
            { ok: false, error_code: "account_not_found", error: `Account not found: ${account}` },
            404,
          );
        }
        return jsonResponse(this.getStatus(account), 200);
      }

      if (req.method === "GET" && pathname === "/v1/accounts") {
        const accounts = this.listAccountStatuses();
        return jsonResponse(
          {
            ok: true,
            default_account: this.getDefaultWorker()?.alias ?? null,
            accounts,
          },
          200,
        );
      }

      if (req.method === "POST" && pathname === "/v1/accounts/default") {
        const payload = (await req.json()) as { alias?: string };
        if (!payload.alias?.trim()) {
          return jsonResponse({ ok: false, error_code: "invalid_args", error: "alias is required" }, 400);
        }
        try {
          await setDefaultAccountAtomic({
            accountsPath: this.config.accountsPath,
            legacyCredentialsPath: this.config.credentialsPath,
            alias: payload.alias,
          });
          await this.reloadCredentials();
          return jsonResponse(
            {
              ok: true,
              default_account: this.getDefaultWorker()?.alias ?? null,
              accounts: this.listAccountStatuses(),
            },
            200,
          );
        } catch (err) {
          return jsonResponse(
            { ok: false, error_code: "account_not_found", error: err instanceof Error ? err.message : String(err) },
            404,
          );
        }
      }

      if (req.method === "POST" && pathname === "/v1/accounts/remove") {
        const payload = (await req.json()) as { alias?: string };
        if (!payload.alias?.trim()) {
          return jsonResponse({ ok: false, error_code: "invalid_args", error: "alias is required" }, 400);
        }
        try {
          const { removed } = await removeAccountAtomic({
            accountsPath: this.config.accountsPath,
            legacyCredentialsPath: this.config.credentialsPath,
            alias: payload.alias,
          });
          await this.reloadCredentials();
          return jsonResponse(
            {
              ok: true,
              removed: removed.alias,
              default_account: this.getDefaultWorker()?.alias ?? null,
              accounts: this.listAccountStatuses(),
            },
            200,
          );
        } catch (err) {
          return jsonResponse(
            { ok: false, error_code: "account_not_found", error: err instanceof Error ? err.message : String(err) },
            404,
          );
        }
      }

      if (req.method === "POST" && pathname === "/v1/reload") {
        const res = await this.reloadCredentials();
        return jsonResponse({ ok: true, ...res, status: this.getStatus() }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/circuit-reset") {
        let payload: { account?: string; all?: boolean } = {};
        try {
          const text = await req.text();
          if (text.trim()) payload = JSON.parse(text) as { account?: string; all?: boolean };
        } catch {
          payload = {};
        }

        const resetAliases: string[] = [];
        if (payload.all) {
          for (const w of this.workers.values()) {
            w.guard.resetCircuitBreaker();
            resetAliases.push(w.alias);
          }
          this.logFn("info", `Risk-control circuit breaker reset for all accounts (${resetAliases.join(", ")})`);
          return jsonResponse(
            {
              ok: true,
              reset_accounts: resetAliases,
              state: this.getEffectiveState(),
            },
            200,
          );
        }

        const targetAlias = payload.account?.trim();
        const worker = targetAlias ? this.workers.get(targetAlias) : this.getDefaultWorker();
        if (!worker) {
          return jsonResponse(
            {
              ok: false,
              error_code: targetAlias ? "account_not_found" : "awaiting_login",
              error: targetAlias
                ? `Account not found: ${targetAlias}`
                : "No bound account available to reset.",
            },
            targetAlias ? 404 : 400,
          );
        }
        const cb = worker.guard.resetCircuitBreaker();
        this.logFn("info", `[${worker.alias}] Risk-control circuit breaker manually reset`);
        return jsonResponse(
          {
            ok: true,
            account: worker.alias,
            reset_accounts: [worker.alias],
            circuit_breaker: cb,
            state: worker.getEffectiveState(),
          },
          200,
        );
      }

      if (req.method === "POST" && pathname === "/v1/send") {
        const payload = (await req.json()) as SendRequestPayload;
        const result = await this.handleSend(payload);
        return jsonResponse(result.body, result.status);
      }

      if (req.method === "POST" && pathname === "/v1/tokens") {
        const payload = (await req.json()) as {
          account?: string;
          to?: string;
          ttl_ms?: number;
          max_uses?: number | null;
          priority?: SendPriority;
          scopes?: PushTokenScope[];
          label?: string;
        };

        const explicitAccount = payload.account?.trim();
        const worker = explicitAccount ? this.workers.get(explicitAccount) : this.getDefaultWorker();
        if (!worker) {
          return jsonResponse(
            {
              ok: false,
              error_code: explicitAccount ? "account_not_found" : "awaiting_login",
              error: explicitAccount
                ? `Account '${explicitAccount}' is not bound.`
                : "No bound WeChat account available.",
            },
            explicitAccount ? 404 : 503,
          );
        }

        let peerId = payload.to?.trim() || worker.credentials.ilink_user_id?.trim() || "";
        if (!peerId) {
          const peers = this.store.listRawPeers(worker.alias);
          const ownerPeer = peers.find((p) => p.is_owner === 1);
          if (ownerPeer) {
            peerId = ownerPeer.peer_id;
          } else if (peers.length === 1) {
            peerId = peers[0].peer_id;
          }
        }
        if (!peerId) {
          return jsonResponse(
            {
              ok: false,
              error_code: "no_peer_bound",
              error: `No target peer_id resolved for account '${worker.alias}'. Specify --to <peer_id>.`,
            },
            400,
          );
        }

        const ttlMs = payload.ttl_ms ?? this.config.pushTokenDefaultTtlMs;
        if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
          return jsonResponse(
            { ok: false, error_code: "invalid_args", error: "ttl_ms must be a positive number." },
            400,
          );
        }
        if (ttlMs > this.config.pushTokenMaxTtlMs) {
          return jsonResponse(
            {
              ok: false,
              error_code: "ttl_exceeds_max",
              error: `Requested TTL (${Math.ceil(ttlMs / 1000)}s) exceeds maximum allowed (${Math.floor(this.config.pushTokenMaxTtlMs / 1000)}s).`,
            },
            400,
          );
        }

        const priority: SendPriority =
          payload.priority === "urgent" ? "urgent" : payload.priority === undefined || payload.priority === "normal" ? "normal" : (() => {
            throw Object.assign(new Error(`Invalid priority '${String(payload.priority)}'. Use 'normal' or 'urgent'.`), { httpStatus: 400 });
          })();

        const rawScopes = payload.scopes ?? ["send_text", "send_file"];
        const validScopes: PushTokenScope[] = [];
        for (const s of rawScopes) {
          if (s !== "send_text" && s !== "send_file") {
            return jsonResponse(
              {
                ok: false,
                error_code: "invalid_args",
                error: `Invalid scope '${String(s)}'. Allowed scopes: send_text, send_file.`,
              },
              400,
            );
          }
          if (!validScopes.includes(s)) validScopes.push(s);
        }
        if (validScopes.length === 0) {
          return jsonResponse(
            { ok: false, error_code: "invalid_args", error: "At least one scope (send_text, send_file) is required." },
            400,
          );
        }

        const created = this.store.createPushToken({
          account_alias: worker.alias,
          peer_id: peerId,
          scopes: validScopes,
          priority,
          max_uses: payload.max_uses,
          ttl_ms: ttlMs,
          label: payload.label,
        });

        const urlInfo = this.pushHttp.getPushUrlInfo();
        const bestUrl = urlInfo.tailscale_push_url ?? urlInfo.push_url ?? `http://127.0.0.1:${this.config.pushHttpPort}/v1/push`;
        const curlExample = validScopes.includes("send_file")
          ? `curl -fsS -X POST -H "Authorization: Bearer ${created.token}" -F "file=@/path/to/qr.png" -F "text=请扫码登录" "${bestUrl}"`
          : `curl -fsS -X POST -H "Authorization: Bearer ${created.token}" -H "Content-Type: application/json" -d '{"text":"hello"}' "${bestUrl}"`;

        this.logFn(
          "info",
          `[${worker.alias}] Created push token ${created.record.token_id} (peer=${peerId}, priority=${priority}, max_uses=${created.record.max_uses ?? "unlimited"}, expires=${created.record.expires_at}, label=${created.record.label || "-"})`,
        );

        return jsonResponse(
          {
            ok: true,
            token_id: created.record.token_id,
            token: created.token,
            account: created.record.account,
            peer_id: created.record.peer_id,
            scopes: created.record.scopes,
            priority: created.record.priority,
            max_uses: created.record.max_uses,
            uses_remaining: created.record.uses_remaining,
            expires_at_ms: created.record.expires_at_ms,
            expires_at: created.record.expires_at,
            label: created.record.label,
            push_url: urlInfo.push_url,
            tailscale_push_url: urlInfo.tailscale_push_url,
            push_urls: urlInfo.push_urls,
            curl_example: curlExample,
          },
          200,
        );
      }

      if (req.method === "GET" && pathname === "/v1/tokens") {
        const account = url.searchParams.get("account")?.trim() || undefined;
        const includeInactive =
          url.searchParams.get("all") === "1" || url.searchParams.get("all") === "true";
        const tokens: PushTokenPublic[] = this.store.listPushTokens({ account, includeInactive });
        return jsonResponse(
          {
            ok: true,
            account: account ?? null,
            tokens,
          },
          200,
        );
      }

      if (req.method === "POST" && pathname === "/v1/tokens/revoke") {
        const payload = (await req.json()) as { token_id?: string };
        const tokenId = payload.token_id?.trim();
        if (!tokenId) {
          return jsonResponse(
            { ok: false, error_code: "invalid_args", error: "token_id is required." },
            400,
          );
        }
        const revoked = this.store.revokePushToken(tokenId);
        if (!revoked) {
          return jsonResponse(
            { ok: false, error_code: "token_not_found", error: `Push token not found: ${tokenId}` },
            404,
          );
        }
        this.logFn("info", `[${revoked.account}] Revoked push token ${revoked.token_id}`);
        return jsonResponse({ ok: true, token: revoked }, 200);
      }

      if (req.method === "GET" && pathname === "/v1/inbox") {
        const account = url.searchParams.get("account")?.trim() || undefined;
        const cursor = url.searchParams.get("cursor") || undefined;
        const unread = url.searchParams.get("unread") === "1" || url.searchParams.get("unread") === "true";
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
        const peer = url.searchParams.get("peer") || undefined;
        const sinceMsRaw = url.searchParams.get("since_ms");
        const sinceMs = sinceMsRaw ? Number.parseInt(sinceMsRaw, 10) : undefined;
        const data = this.store.queryInbox({ account, cursor, unread, limit, peer, sinceMs });
        return jsonResponse({ ok: true, ...data }, 200);
      }

      if (req.method === "GET" && pathname.startsWith("/v1/read/")) {
        const id = decodeURIComponent(pathname.slice("/v1/read/".length));
        const account = url.searchParams.get("account")?.trim() || undefined;
        const msg = this.store.getMessageByIdOrSeq(id, account);
        if (!msg) {
          return jsonResponse({ ok: false, error_code: "not_found", error: `Message not found: ${id}` }, 404);
        }
        return jsonResponse({ ok: true, message: msg }, 200);
      }

      if (req.method === "GET" && pathname === "/v1/files") {
        const account = url.searchParams.get("account")?.trim() || undefined;
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
        const peer = url.searchParams.get("peer") || undefined;
        const sinceMsRaw = url.searchParams.get("since_ms");
        const sinceMs = sinceMsRaw ? Number.parseInt(sinceMsRaw, 10) : undefined;
        const files = this.store.listFiles({ account, limit, peer, sinceMs });
        return jsonResponse({ ok: true, account: account ?? null, files }, 200);
      }

      if (req.method === "POST" && pathname === "/v1/ack") {
        const payload = (await req.json()) as { account?: string; cursor?: string; up_to?: string };
        if (!payload.cursor?.trim() || !payload.up_to?.trim()) {
          return jsonResponse(
            { ok: false, error_code: "invalid_args", error: "Both cursor and up_to are required" },
            400,
          );
        }
        const ack = this.store.ackCursor(payload.cursor.trim(), payload.up_to.trim(), payload.account);
        return jsonResponse({ ok: true, ...ack }, 200);
      }

      if (req.method === "GET" && pathname === "/v1/watch") {
        const account = url.searchParams.get("account")?.trim() || undefined;
        const cursor = url.searchParams.get("cursor") || undefined;
        const encoder = new TextEncoder();
        let entry: { account?: string; cb: (msg: MessageRecord) => void } | null = null;
        let heartbeat: ReturnType<typeof setInterval> | null = null;

        const stream = new ReadableStream<Uint8Array>({
          start: (controller) => {
            if (cursor) {
              const backlog = this.store.queryInbox({ account, cursor, unread: true, limit: 200 });
              for (const m of backlog.messages) {
                controller.enqueue(encoder.encode(`${JSON.stringify(m)}\n`));
              }
            }
            entry = {
              account,
              cb: (msg: MessageRecord) => {
                controller.enqueue(encoder.encode(`${JSON.stringify(msg)}\n`));
              },
            };
            this.watchSubscribers.add(entry);
            heartbeat = setInterval(() => {
              try {
                controller.enqueue(encoder.encode(""));
              } catch {
                // Closed
              }
            }, 30_000);
          },
          cancel: () => {
            if (entry) this.watchSubscribers.delete(entry);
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
