import readline from "node:readline/promises";
import QRCode from "qrcode";
import type { WxclawConfig } from "../config.ts";
import { fetchBotQrCode, pollQrCodeStatus } from "../protocol/client.ts";
import {
  ensureStateDir,
  getLocalTokenListSync,
  loadCredentialsSync,
  saveCredentialsAtomic,
} from "../store/credentials.ts";
import { ipcRequest } from "./ipc-client.ts";

export interface LoginOptions {
  config: WxclawConfig;
  timeoutSec?: number;
  json?: boolean;
  /** Optional custom PIN reader for automated tests */
  promptVerifyCode?: () => Promise<string>;
}

export interface LoginResult {
  ok: boolean;
  status: "confirmed" | "binded_redirect" | "timeout" | "failed";
  ilink_bot_id?: string;
  ilink_user_id?: string;
  baseurl?: string;
  qr_png_path?: string;
  daemon_reloaded?: boolean;
  error?: string;
}

const MAX_QR_REFRESHES = 3;

async function promptPinFromTerminal(): Promise<string> {
  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stderr,
  });
  try {
    const answer = await rl.question("WeChat requires pairing digits shown on your phone. Enter verify code: ");
    return answer.trim();
  } finally {
    rl.close();
  }
}

async function renderAndSaveQr(params: {
  qrContent: string;
  pngPath: string;
  jsonMode: boolean;
  refreshIndex: number;
}): Promise<void> {
  await QRCode.toFile(params.pngPath, params.qrContent, {
    type: "png",
    width: 360,
    margin: 2,
    errorCorrectionLevel: "M",
  });

  if (!params.jsonMode) {
    const ascii = await QRCode.toString(params.qrContent, { type: "terminal", small: true });
    console.log("");
    if (params.refreshIndex > 1) {
      console.log(`QR code refreshed (${params.refreshIndex}/${MAX_QR_REFRESHES}). Scan with WeChat:`);
    } else {
      console.log("Scan this QR code with WeChat to bind ClawBot:");
    }
    console.log(ascii);
    console.log(`QR URL: ${params.qrContent}`);
    console.log(`QR PNG: ${params.pngPath}`);
    console.log("");
  }
}

async function notifyDaemonReload(socketPath: string): Promise<boolean> {
  try {
    const res = await ipcRequest<{ ok: boolean }>({
      socketPath,
      method: "POST",
      path: "/v1/reload",
      timeoutMs: 5_000,
    });
    return res.status === 200 && Boolean(res.data?.ok);
  } catch {
    return false;
  }
}

/**
 * Interactive QR login aligned with iLink 3.0 protocol (handles all 8 QR poll statuses).
 */
export async function runQrLogin(opts: LoginOptions): Promise<LoginResult> {
  const { config } = opts;
  const timeoutSec = Math.max(10, opts.timeoutSec ?? 180);
  const deadlineMs = Date.now() + timeoutSec * 1000;
  const jsonMode = Boolean(opts.json);
  const readPin = opts.promptVerifyCode ?? promptPinFromTerminal;

  await ensureStateDir(config.stateDir);
  const localTokenList = getLocalTokenListSync(config.credentialsPath);

  let refreshCount = 1;
  let pollBaseUrl = config.apiBaseUrl;
  let verifyCode: string | undefined;
  let scannedNotified = false;

  let qr = await fetchBotQrCode({
    baseUrl: config.apiBaseUrl,
    localTokenList,
    routeTag: config.routeTag,
  });

  await renderAndSaveQr({
    qrContent: qr.qrcode_img_content,
    pngPath: config.loginQrPngPath,
    jsonMode,
    refreshIndex: refreshCount,
  });

  while (Date.now() < deadlineMs) {
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0) break;

    const pollTimeoutMs = Math.min(35_000, remainingMs);
    const statusResp = await pollQrCodeStatus({
      baseUrl: pollBaseUrl,
      qrcode: qr.qrcode,
      verifyCode,
      timeoutMs: pollTimeoutMs,
      routeTag: config.routeTag,
    });

    const st = statusResp.status ?? "wait";

    if (st === "wait") {
      continue;
    }

    if (st === "scaned_but_redirect") {
      if (statusResp.redirect_host?.trim()) {
        const host = statusResp.redirect_host.trim().replace(/^https?:\/\//, "").replace(/\/+$/, "");
        pollBaseUrl = `https://${host}`;
      }
      if (!scannedNotified && !jsonMode) {
        console.log("QR code scanned; following IDC redirect and waiting for confirmation on phone...");
        scannedNotified = true;
      }
      continue;
    }

    if (st === "scaned") {
      if (verifyCode) {
        // Per protocol 3.0: digits accepted, drop stored digits so later polls omit verify_code
        verifyCode = undefined;
      }
      if (!scannedNotified && !jsonMode) {
        console.log("QR code scanned! Please confirm login on your phone...");
        scannedNotified = true;
      }
      continue;
    }

    if (st.includes("need_verifycode")) {
      verifyCode = await readPin();
      if (!verifyCode) {
        return {
          ok: false,
          status: "failed",
          qr_png_path: config.loginQrPngPath,
          error: "Empty verify_code entered",
        };
      }
      continue;
    }

    if (st === "expired" || st === "verify_code_blocked") {
      verifyCode = undefined;
      scannedNotified = false;
      refreshCount += 1;
      if (refreshCount > MAX_QR_REFRESHES) {
        return {
          ok: false,
          status: "failed",
          qr_png_path: config.loginQrPngPath,
          error: `QR code ${st} after ${MAX_QR_REFRESHES} attempts. Please run 'wxclaw login' again.`,
        };
      }
      pollBaseUrl = config.apiBaseUrl;
      qr = await fetchBotQrCode({
        baseUrl: config.apiBaseUrl,
        localTokenList,
        routeTag: config.routeTag,
      });
      await renderAndSaveQr({
        qrContent: qr.qrcode_img_content,
        pngPath: config.loginQrPngPath,
        jsonMode,
        refreshIndex: refreshCount,
      });
      continue;
    }

    if (st === "binded_redirect") {
      const existing = loadCredentialsSync(config.credentialsPath);
      const reloaded = await notifyDaemonReload(config.socketPath);
      return {
        ok: true,
        status: "binded_redirect",
        ilink_bot_id: existing?.ilink_bot_id,
        ilink_user_id: existing?.ilink_user_id,
        baseurl: existing?.baseurl,
        qr_png_path: config.loginQrPngPath,
        daemon_reloaded: reloaded,
      };
    }

    if (st === "confirmed") {
      if (!statusResp.bot_token || !statusResp.ilink_bot_id) {
        return {
          ok: false,
          status: "failed",
          qr_png_path: config.loginQrPngPath,
          error: "Server returned confirmed status without bot_token or ilink_bot_id",
        };
      }

      const saved = await saveCredentialsAtomic(config.credentialsPath, {
        bot_token: statusResp.bot_token,
        ilink_bot_id: statusResp.ilink_bot_id,
        baseurl: statusResp.baseurl?.trim() || config.apiBaseUrl,
        ilink_user_id: statusResp.ilink_user_id?.trim() || "",
      });

      const reloaded = await notifyDaemonReload(config.socketPath);

      return {
        ok: true,
        status: "confirmed",
        ilink_bot_id: saved.ilink_bot_id,
        ilink_user_id: saved.ilink_user_id,
        baseurl: saved.baseurl,
        qr_png_path: config.loginQrPngPath,
        daemon_reloaded: reloaded,
      };
    }
  }

  return {
    ok: false,
    status: "timeout",
    qr_png_path: config.loginQrPngPath,
    error: `Login timed out after ${timeoutSec}s waiting for QR scan/confirmation.`,
  };
}
