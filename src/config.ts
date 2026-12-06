import os from "node:os";
import path from "node:path";

export const WXCLAW_VERSION = "0.2.0";
export const UPSTREAM_PROTOCOL_VERSION = "3.0.1";
export const CHANNEL_VERSION = `${UPSTREAM_PROTOCOL_VERSION}/wxclaw-${WXCLAW_VERSION}`;
export const ILINK_APP_ID = "bot";
/** 0x00MMNNPP for 3.0.1 = (3 << 16) | (0 << 8) | 1 = 196609 */
export const ILINK_APP_CLIENT_VERSION = String((3 << 16) | (0 << 8) | 1);
export const BOT_AGENT = `wxclaw/${WXCLAW_VERSION}`;

export const DEFAULT_API_BASE_URL = "https://ilinkai.weixin.qq.com";
export const DEFAULT_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c";

export function getDefaultStateDir(): string {
  const xdgStateHome = process.env.XDG_STATE_HOME?.trim();
  return path.join(xdgStateHome || path.join(os.homedir(), ".local", "state"), "wxclaw");
}

export const DEFAULT_STATE_DIR = getDefaultStateDir();

export interface WxclawConfig {
  stateDir: string;
  /** Primary multi-account credentials file (0600). */
  accountsPath: string;
  /** Legacy single-account credentials file (auto-migrated if present). */
  credentialsPath: string;
  dbPath: string;
  socketPath: string;
  inboxDir: string;
  loginQrPngPath: string;
  apiBaseUrl: string;
  cdnBaseUrl: string;
  routeTag?: string;
  rateLimitMax: number;
  rateLimitWindowMs: number;
  minSendIntervalMs: number;
  inboundMaxBytes: number;
  outboundSoftMaxBytes: number;
  outboundHardMaxBytes: number;
  pollTimeoutMs: number;
  activeWindowMs: number;
  maxTextChunkChars: number;
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw.trim() === "") return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

export function loadConfig(overrides?: Partial<WxclawConfig>): WxclawConfig {
  const stateDir =
    overrides?.stateDir ?? (process.env.WXCLAW_STATE_DIR?.trim() || getDefaultStateDir());
  return {
    stateDir,
    accountsPath: overrides?.accountsPath ?? path.join(stateDir, "accounts.json"),
    credentialsPath: overrides?.credentialsPath ?? path.join(stateDir, "credentials.json"),
    dbPath: overrides?.dbPath ?? path.join(stateDir, "wxclaw.sqlite"),
    socketPath: overrides?.socketPath ?? path.join(stateDir, "daemon.sock"),
    inboxDir: overrides?.inboxDir ?? path.join(stateDir, "inbox"),
    loginQrPngPath: overrides?.loginQrPngPath ?? path.join(stateDir, "login-qr.png"),
    apiBaseUrl: overrides?.apiBaseUrl ?? process.env.WXCLAW_API_BASE_URL ?? DEFAULT_API_BASE_URL,
    cdnBaseUrl: overrides?.cdnBaseUrl ?? process.env.WXCLAW_CDN_BASE_URL ?? DEFAULT_CDN_BASE_URL,
    routeTag: overrides?.routeTag ?? (process.env.WXCLAW_ROUTE_TAG?.trim() || undefined),
    rateLimitMax:
      overrides?.rateLimitMax ?? parsePositiveInt(process.env.WXCLAW_RATE_LIMIT_MAX, 5),
    rateLimitWindowMs:
      overrides?.rateLimitWindowMs ??
      parsePositiveInt(process.env.WXCLAW_RATE_LIMIT_WINDOW_MS, 5 * 60 * 1000),
    minSendIntervalMs:
      overrides?.minSendIntervalMs ??
      parsePositiveInt(process.env.WXCLAW_MIN_SEND_INTERVAL_MS, 2_000),
    inboundMaxBytes:
      overrides?.inboundMaxBytes ??
      parsePositiveInt(process.env.WXCLAW_INBOUND_MAX_BYTES, 100 * 1024 * 1024),
    outboundSoftMaxBytes:
      overrides?.outboundSoftMaxBytes ??
      parsePositiveInt(process.env.WXCLAW_OUTBOUND_SOFT_MAX_BYTES, 50 * 1024 * 1024),
    outboundHardMaxBytes:
      overrides?.outboundHardMaxBytes ??
      parsePositiveInt(process.env.WXCLAW_OUTBOUND_HARD_MAX_BYTES, 100 * 1024 * 1024),
    pollTimeoutMs:
      overrides?.pollTimeoutMs ?? parsePositiveInt(process.env.WXCLAW_POLL_TIMEOUT_MS, 35_000),
    activeWindowMs:
      overrides?.activeWindowMs ??
      parsePositiveInt(process.env.WXCLAW_WINDOW_MS, 24 * 60 * 60 * 1000),
    maxTextChunkChars:
      overrides?.maxTextChunkChars ??
      parsePositiveInt(process.env.WXCLAW_MAX_TEXT_CHUNK_CHARS, 1800),
  };
}
