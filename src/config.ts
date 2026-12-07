import os from "node:os";
import path from "node:path";

export const WXCLAW_VERSION = "0.3.0";
export const UPSTREAM_PROTOCOL_VERSION = "3.0.1";
export const CHANNEL_VERSION = `${UPSTREAM_PROTOCOL_VERSION}/wxclaw-${WXCLAW_VERSION}`;
export const ILINK_APP_ID = "bot";
/** 0x00MMNNPP for 3.0.1 = (3 << 16) | (0 << 8) | 1 = 196609 */
export const ILINK_APP_CLIENT_VERSION = String((3 << 16) | (0 << 8) | 1);
export const BOT_AGENT = `wxclaw/${WXCLAW_VERSION}`;

export const DEFAULT_API_BASE_URL = "https://ilinkai.weixin.qq.com";
export const DEFAULT_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c";
export const DEFAULT_PUSH_HTTP_PORT = 18791;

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
  pushTempDir: string;
  loginQrPngPath: string;
  apiBaseUrl: string;
  cdnBaseUrl: string;
  routeTag?: string;
  rateLimitMax: number;
  rateLimitUrgentReserve: number;
  rateLimitWindowMs: number;
  minSendIntervalMs: number;
  inboundMaxBytes: number;
  outboundSoftMaxBytes: number;
  outboundHardMaxBytes: number;
  pollTimeoutMs: number;
  activeWindowMs: number;
  maxTextChunkChars: number;
  pushHttpEnable: boolean;
  pushHttpHosts: string[];
  pushHttpPort: number;
  pushHttpAllowPublicBind: boolean;
  pushTokenDefaultTtlMs: number;
  pushTokenMaxTtlMs: number;
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw.trim() === "") return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

function parseBoolEnv(raw: string | undefined, fallback: boolean): boolean {
  if (raw === undefined || raw.trim() === "") return fallback;
  const norm = raw.trim().toLowerCase();
  if (norm === "1" || norm === "true" || norm === "yes" || norm === "on") return true;
  if (norm === "0" || norm === "false" || norm === "no" || norm === "off") return false;
  return fallback;
}

export function isTailscaleIpv4(ip: string): boolean {
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip.trim());
  if (!m) return false;
  const a = Number(m[1]);
  const b = Number(m[2]);
  const c = Number(m[3]);
  const d = Number(m[4]);
  if (a > 255 || b > 255 || c > 255 || d > 255) return false;
  // RFC 6598 CGNAT 100.64.0.0/10 (used by Tailscale)
  return a === 100 && b >= 64 && b <= 127;
}

export function isSafePrivateHost(host: string): boolean {
  const h = host.trim().toLowerCase();
  if (!h) return false;
  if (h === "0.0.0.0" || h === "::" || h === "*" || h === "[::]") return false;
  if (h === "localhost" || h === "::1" || h === "[::1]") return true;

  // Strip optional brackets for IPv6
  const unbracketed = h.startsWith("[") && h.endsWith("]") ? h.slice(1, -1) : h;
  if (unbracketed === "::1") return true;
  // IPv6 ULA (fc00::/7) or link-local (fe80::/10)
  if (unbracketed.includes(":")) {
    return /^f[cd][0-9a-f]{2}:/i.test(unbracketed) || /^fe[89ab][0-9a-f]:/i.test(unbracketed);
  }

  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(unbracketed);
  if (!m) return false;
  const a = Number(m[1]);
  const b = Number(m[2]);
  const c = Number(m[3]);
  const d = Number(m[4]);
  if (a > 255 || b > 255 || c > 255 || d > 255) return false;

  // 127.0.0.0/8 loopback
  if (a === 127) return true;
  // 100.64.0.0/10 Tailscale / CGNAT
  if (a === 100 && b >= 64 && b <= 127) return true;
  // 10.0.0.0/8 RFC 1918
  if (a === 10) return true;
  // 172.16.0.0/12 RFC 1918
  if (a === 172 && b >= 16 && b <= 31) return true;
  // 192.168.0.0/16 RFC 1918
  if (a === 192 && b === 168) return true;
  // 169.254.0.0/16 link-local
  if (a === 169 && b === 254) return true;

  return false;
}

export function detectLocalTailscaleIpv4s(): string[] {
  const result: string[] = [];
  const ifaces = os.networkInterfaces();
  for (const entries of Object.values(ifaces)) {
    if (!entries) continue;
    for (const info of entries) {
      if (info.family === "IPv4" && !info.internal && isTailscaleIpv4(info.address)) {
        if (!result.includes(info.address)) {
          result.push(info.address);
        }
      }
    }
  }
  return result;
}

function parsePushHttpHosts(raw: string | undefined): string[] {
  if (!raw || !raw.trim()) {
    return ["127.0.0.1"];
  }
  const trimmed = raw.trim();
  if (trimmed.toLowerCase() === "auto") {
    return ["127.0.0.1", ...detectLocalTailscaleIpv4s()];
  }
  const hosts: string[] = [];
  for (const part of trimmed.split(",")) {
    const item = part.trim();
    if (!item) continue;
    if (item.toLowerCase() === "tailscale") {
      for (const ip of detectLocalTailscaleIpv4s()) {
        if (!hosts.includes(ip)) hosts.push(ip);
      }
      continue;
    }
    if (!hosts.includes(item)) {
      hosts.push(item);
    }
  }
  return hosts.length > 0 ? hosts : ["127.0.0.1"];
}

export function loadConfig(overrides?: Partial<WxclawConfig>): WxclawConfig {
  const stateDir =
    overrides?.stateDir ?? (process.env.WXCLAW_STATE_DIR?.trim() || getDefaultStateDir());
  const rateLimitMax =
    overrides?.rateLimitMax ?? parsePositiveInt(process.env.WXCLAW_RATE_LIMIT_MAX, 5);

  const envReserveRaw = process.env.WXCLAW_RATE_LIMIT_URGENT_RESERVE;
  const rawReserve =
    overrides?.rateLimitUrgentReserve ??
    (envReserveRaw !== undefined && envReserveRaw.trim() !== ""
      ? parsePositiveInt(envReserveRaw, 1)
      : rateLimitMax >= 3
        ? 1
        : 0);
  const rateLimitUrgentReserve = Math.max(0, Math.min(rawReserve, Math.max(0, rateLimitMax - 1)));

  const rawHostsEnv = process.env.WXCLAW_PUSH_HTTP_HOST ?? process.env.WXCLAW_PUSH_HTTP_BIND;

  return {
    stateDir,
    accountsPath: overrides?.accountsPath ?? path.join(stateDir, "accounts.json"),
    credentialsPath: overrides?.credentialsPath ?? path.join(stateDir, "credentials.json"),
    dbPath: overrides?.dbPath ?? path.join(stateDir, "wxclaw.sqlite"),
    socketPath: overrides?.socketPath ?? path.join(stateDir, "daemon.sock"),
    inboxDir: overrides?.inboxDir ?? path.join(stateDir, "inbox"),
    pushTempDir: overrides?.pushTempDir ?? path.join(stateDir, "tmp-push"),
    loginQrPngPath: overrides?.loginQrPngPath ?? path.join(stateDir, "login-qr.png"),
    apiBaseUrl: overrides?.apiBaseUrl ?? process.env.WXCLAW_API_BASE_URL ?? DEFAULT_API_BASE_URL,
    cdnBaseUrl: overrides?.cdnBaseUrl ?? process.env.WXCLAW_CDN_BASE_URL ?? DEFAULT_CDN_BASE_URL,
    routeTag: overrides?.routeTag ?? (process.env.WXCLAW_ROUTE_TAG?.trim() || undefined),
    rateLimitMax,
    rateLimitUrgentReserve,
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
    pushHttpEnable:
      overrides?.pushHttpEnable ?? parseBoolEnv(process.env.WXCLAW_PUSH_HTTP_ENABLE, true),
    pushHttpHosts: overrides?.pushHttpHosts ?? parsePushHttpHosts(rawHostsEnv),
    pushHttpPort:
      overrides?.pushHttpPort ??
      parsePositiveInt(process.env.WXCLAW_PUSH_HTTP_PORT, DEFAULT_PUSH_HTTP_PORT),
    pushHttpAllowPublicBind:
      overrides?.pushHttpAllowPublicBind ??
      parseBoolEnv(process.env.WXCLAW_PUSH_HTTP_ALLOW_PUBLIC_BIND, false),
    pushTokenDefaultTtlMs:
      overrides?.pushTokenDefaultTtlMs ??
      parsePositiveInt(process.env.WXCLAW_PUSH_TOKEN_DEFAULT_TTL_MS, 10 * 60 * 1000),
    pushTokenMaxTtlMs:
      overrides?.pushTokenMaxTtlMs ??
      parsePositiveInt(process.env.WXCLAW_PUSH_TOKEN_MAX_TTL_MS, 24 * 60 * 60 * 1000),
  };
}
