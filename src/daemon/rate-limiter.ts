import type { CircuitBreakerState, SendPriority, WxclawStore } from "../store/db.ts";

export interface RateLimitSnapshot {
  used: number;
  limit: number;
  remaining: number;
  urgent_reserve: number;
  normal_limit: number;
  normal_remaining: number;
  urgent_remaining: number;
  window_sec: number;
  next_slot_in_sec: number;
}

export type CapacityCheckResult =
  | { ok: true; used: number; limit: number; remaining: number; priority: SendPriority }
  | {
      ok: false;
      used: number;
      limit: number;
      remaining: number;
      priority: SendPriority;
      waitMs: number;
      retryAfterSec: number;
    };

export class RateLimitError extends Error {
  readonly retryAfterSec: number;
  readonly accountAlias: string;
  readonly priority: SendPriority;

  constructor(
    accountAlias: string,
    retryAfterSec: number,
    used: number,
    limit: number,
    windowSec: number,
    priority: SendPriority = "normal",
    totalMax?: number,
  ) {
    const reserveNote =
      priority === "normal" && totalMax != null && totalMax > limit
        ? ` (${totalMax - limit} slot(s) reserved for urgent priority)`
        : "";
    super(
      `Account '${accountAlias}' ${priority} outbound rate limit reached (${used}/${limit} in ${windowSec}s${reserveNote}). Retry after ${retryAfterSec}s.`,
    );
    this.name = "RateLimitError";
    this.accountAlias = accountAlias;
    this.retryAfterSec = retryAfterSec;
    this.priority = priority;
  }
}

export class CircuitBreakerOpenError extends Error {
  readonly breaker: CircuitBreakerState;
  readonly accountAlias: string;

  constructor(accountAlias: string, breaker: CircuitBreakerState) {
    super(
      `Account '${accountAlias}' risk-control circuit breaker is TRIPPED (${breaker.reason ?? "silent drop detected"}). Outbound sending is halted for this account. Wait for cooldown and run 'wxclaw circuit-reset --account ${accountAlias}'.`,
    );
    this.name = "CircuitBreakerOpenError";
    this.accountAlias = accountAlias;
    this.breaker = breaker;
  }
}

/**
 * Per-account priority outbound serializer + sliding-window rate limiter
 * (with urgent reserve slot) + persistent circuit breaker.
 */
export class OutboundGuard {
  readonly accountAlias: string;
  private readonly store: WxclawStore;
  private readonly maxPerWindow: number;
  private readonly urgentReserve: number;
  private readonly windowMs: number;
  private readonly minIntervalMs: number;

  private running = false;
  private urgentQueue: Array<() => void> = [];
  private normalQueue: Array<() => void> = [];
  private lastSendAtMs = 0;

  constructor(params: {
    accountAlias: string;
    store: WxclawStore;
    maxPerWindow: number;
    urgentReserve?: number;
    windowMs: number;
    minIntervalMs: number;
  }) {
    this.accountAlias = params.accountAlias;
    this.store = params.store;
    this.maxPerWindow = params.maxPerWindow;
    const rawReserve = params.urgentReserve ?? 0;
    this.urgentReserve = Math.max(0, Math.min(Math.floor(rawReserve), Math.max(0, params.maxPerWindow - 1)));
    this.windowMs = params.windowMs;
    this.minIntervalMs = params.minIntervalMs;
  }

  get normalLimit(): number {
    return Math.max(0, this.maxPerWindow - this.urgentReserve);
  }

  get urgentLimit(): number {
    return this.maxPerWindow;
  }

  effectiveLimit(priority: SendPriority = "normal"): number {
    return priority === "urgent" ? this.urgentLimit : this.normalLimit;
  }

  /**
   * Serialize outbound operations for this account.
   * Urgent tasks jump ahead of queued normal tasks while preserving FIFO within each priority.
   */
  async enqueue<T>(fn: () => Promise<T>, opts?: { priority?: SendPriority }): Promise<T> {
    const priority: SendPriority = opts?.priority === "urgent" ? "urgent" : "normal";

    if (this.running) {
      await new Promise<void>((resolve) => {
        if (priority === "urgent") {
          this.urgentQueue.push(resolve);
        } else {
          this.normalQueue.push(resolve);
        }
      });
    } else {
      this.running = true;
    }

    try {
      return await fn();
    } finally {
      const next = this.urgentQueue.shift() ?? this.normalQueue.shift();
      if (next) {
        next();
      } else {
        this.running = false;
      }
    }
  }

  getCircuitBreaker(): CircuitBreakerState {
    return this.store.getCircuitBreaker(this.accountAlias);
  }

  assertCircuitClosed(): void {
    const cb = this.store.getCircuitBreaker(this.accountAlias);
    if (cb.tripped) {
      throw new CircuitBreakerOpenError(this.accountAlias, cb);
    }
  }

  tripCircuitBreaker(params: { reason: string; agent: string; peer: string }): CircuitBreakerState {
    const state: CircuitBreakerState = {
      tripped: true,
      reason: params.reason,
      tripped_at_ms: Date.now(),
      last_agent: params.agent,
      last_peer: params.peer,
    };
    this.store.setCircuitBreaker(this.accountAlias, state);
    return state;
  }

  resetCircuitBreaker(): CircuitBreakerState {
    this.store.resetCircuitBreaker(this.accountAlias);
    return this.store.getCircuitBreaker(this.accountAlias);
  }

  getRateLimitSnapshot(nowMs = Date.now()): RateLimitSnapshot {
    const timestamps = this.store.getRecentDeliveryTimestamps(this.accountAlias, this.windowMs, nowMs);
    const used = timestamps.length;
    const normalLim = this.normalLimit;
    const urgentRemaining = Math.max(0, this.maxPerWindow - used);
    const normalRemaining = Math.max(0, normalLim - used);
    let nextSlotMs = 0;
    if (urgentRemaining === 0 && timestamps.length > 0) {
      nextSlotMs = Math.max(0, timestamps[0] + this.windowMs - nowMs);
    }
    return {
      used,
      limit: this.maxPerWindow,
      remaining: urgentRemaining,
      urgent_reserve: this.urgentReserve,
      normal_limit: normalLim,
      normal_remaining: normalRemaining,
      urgent_remaining: urgentRemaining,
      window_sec: Math.floor(this.windowMs / 1000),
      next_slot_in_sec: Math.ceil(nextSlotMs / 1000),
    };
  }

  /**
   * Non-blocking capacity check for `neededCount` consecutive sendmessage calls on this account.
   */
  checkCapacity(
    neededCount: number,
    opts?: { priority?: SendPriority; nowMs?: number },
  ): CapacityCheckResult {
    const priority: SendPriority = opts?.priority === "urgent" ? "urgent" : "normal";
    const limit = this.effectiveLimit(priority);

    if (neededCount > limit) {
      throw new Error(
        `Single ${priority} send requires ${neededCount} API calls which exceeds account '${this.accountAlias}' ${priority} window limit (${limit} of ${this.maxPerWindow} per ${Math.floor(this.windowMs / 1000)}s). Reduce files or text chunks.`,
      );
    }

    const now = opts?.nowMs ?? Date.now();
    const timestamps = this.store.getRecentDeliveryTimestamps(this.accountAlias, this.windowMs, now);
    const used = timestamps.length;
    const remaining = Math.max(0, limit - used);

    if (remaining >= neededCount) {
      return { ok: true, used, limit, remaining, priority };
    }

    // Number of oldest timestamps that must expire before (used - expired) <= (limit - neededCount)
    const mustExpireCount = used + neededCount - limit;
    const expiringIdx = Math.max(0, Math.min(mustExpireCount - 1, timestamps.length - 1));
    const waitMs = Math.max(50, (timestamps[expiringIdx] ?? now) + this.windowMs - now);
    const retryAfterSec = Math.ceil(waitMs / 1000);

    return {
      ok: false,
      used,
      limit,
      remaining,
      priority,
      waitMs,
      retryAfterSec,
    };
  }

  /**
   * Check (and optionally wait for) capacity for `neededCount` consecutive sendmessage calls on this account.
   */
  async acquireCapacity(
    neededCount: number,
    opts?: { wait?: boolean; priority?: SendPriority },
  ): Promise<void> {
    const priority: SendPriority = opts?.priority === "urgent" ? "urgent" : "normal";

    while (true) {
      const check = this.checkCapacity(neededCount, { priority });
      if (check.ok) {
        return;
      }

      if (!opts?.wait) {
        throw new RateLimitError(
          this.accountAlias,
          check.retryAfterSec,
          check.used,
          check.limit,
          Math.floor(this.windowMs / 1000),
          priority,
          this.maxPerWindow,
        );
      }

      await new Promise((r) => setTimeout(r, check.waitMs));
    }
  }

  /** Enforce minimum inter-message delay to avoid burst spikes. */
  async waitMinInterval(): Promise<void> {
    if (this.minIntervalMs <= 0) {
      this.lastSendAtMs = Date.now();
      return;
    }
    const now = Date.now();
    const elapsed = now - this.lastSendAtMs;
    if (this.lastSendAtMs > 0 && elapsed < this.minIntervalMs) {
      await new Promise((r) => setTimeout(r, this.minIntervalMs - elapsed));
    }
    this.lastSendAtMs = Date.now();
  }
}
