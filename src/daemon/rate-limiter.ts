import type { CircuitBreakerState, WxclawStore } from "../store/db.ts";

export interface RateLimitSnapshot {
  used: number;
  limit: number;
  remaining: number;
  window_sec: number;
  next_slot_in_sec: number;
}

export class RateLimitError extends Error {
  readonly retryAfterSec: number;

  constructor(retryAfterSec: number, used: number, limit: number, windowSec: number) {
    super(
      `Global outbound rate limit reached (${used}/${limit} in ${windowSec}s). Retry after ${retryAfterSec}s.`,
    );
    this.name = "RateLimitError";
    this.retryAfterSec = retryAfterSec;
  }
}

export class CircuitBreakerOpenError extends Error {
  readonly breaker: CircuitBreakerState;

  constructor(breaker: CircuitBreakerState) {
    super(
      `Risk-control circuit breaker is TRIPPED (${breaker.reason ?? "silent drop detected"}). Outbound sending is halted. Wait for cooldown and run 'wxclaw circuit-reset'.`,
    );
    this.name = "CircuitBreakerOpenError";
    this.breaker = breaker;
  }
}

/**
 * Single-daemon global outbound serializer + sliding-window rate limiter + persistent circuit breaker.
 */
export class OutboundGuard {
  private readonly store: WxclawStore;
  private readonly maxPerWindow: number;
  private readonly windowMs: number;
  private readonly minIntervalMs: number;
  private queueTail: Promise<void> = Promise.resolve();
  private lastSendAtMs = 0;

  constructor(params: {
    store: WxclawStore;
    maxPerWindow: number;
    windowMs: number;
    minIntervalMs: number;
  }) {
    this.store = params.store;
    this.maxPerWindow = params.maxPerWindow;
    this.windowMs = params.windowMs;
    this.minIntervalMs = params.minIntervalMs;
  }

  /** Serialize all outbound operations in strict FIFO order. */
  async enqueue<T>(fn: () => Promise<T>): Promise<T> {
    const prev = this.queueTail;
    let release!: () => void;
    this.queueTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  getCircuitBreaker(): CircuitBreakerState {
    return this.store.getCircuitBreaker();
  }

  assertCircuitClosed(): void {
    const cb = this.store.getCircuitBreaker();
    if (cb.tripped) {
      throw new CircuitBreakerOpenError(cb);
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
    this.store.setCircuitBreaker(state);
    return state;
  }

  resetCircuitBreaker(): CircuitBreakerState {
    this.store.resetCircuitBreaker();
    return this.store.getCircuitBreaker();
  }

  getRateLimitSnapshot(nowMs = Date.now()): RateLimitSnapshot {
    const timestamps = this.store.getRecentDeliveryTimestamps(this.windowMs, nowMs);
    const used = timestamps.length;
    const remaining = Math.max(0, this.maxPerWindow - used);
    let nextSlotMs = 0;
    if (remaining === 0 && timestamps.length > 0) {
      nextSlotMs = Math.max(0, timestamps[0] + this.windowMs - nowMs);
    }
    return {
      used,
      limit: this.maxPerWindow,
      remaining,
      window_sec: Math.floor(this.windowMs / 1000),
      next_slot_in_sec: Math.ceil(nextSlotMs / 1000),
    };
  }

  /**
   * Check capacity for `neededCount` consecutive sendmessage calls.
   * If `wait` is false (default), throws RateLimitError immediately when insufficient slots remain.
   * If `wait` is true, sleeps until enough sliding-window slots free up.
   */
  async acquireCapacity(neededCount: number, opts?: { wait?: boolean }): Promise<void> {
    if (neededCount > this.maxPerWindow) {
      throw new Error(
        `Single send requires ${neededCount} API calls which exceeds global window limit (${this.maxPerWindow} per ${Math.floor(this.windowMs / 1000)}s). Reduce files or text chunks.`,
      );
    }

    while (true) {
      const now = Date.now();
      const timestamps = this.store.getRecentDeliveryTimestamps(this.windowMs, now);
      const remaining = Math.max(0, this.maxPerWindow - timestamps.length);
      if (remaining >= neededCount) {
        return;
      }

      const deficit = neededCount - remaining;
      const expiringIdx = Math.min(deficit - 1, timestamps.length - 1);
      const waitMs = Math.max(50, (timestamps[expiringIdx] ?? now) + this.windowMs - now);
      const retryAfterSec = Math.ceil(waitMs / 1000);

      if (!opts?.wait) {
        throw new RateLimitError(
          retryAfterSec,
          timestamps.length,
          this.maxPerWindow,
          Math.floor(this.windowMs / 1000),
        );
      }

      await new Promise((r) => setTimeout(r, waitMs));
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
