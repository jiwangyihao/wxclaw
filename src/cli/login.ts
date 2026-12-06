import fs from "node:fs/promises";
import path from "node:path";
import readline from "node:readline/promises";
import QRCode from "qrcode";
import type { WxclawConfig } from "../config.ts";
import { fetchBotQrCode, pollQrCodeStatus } from "../protocol/client.ts";
import {
  ensureStateDir,
  getAllLocalTokenListSync,
  loadAccountsSync,
  sanitizeAlias,
  upsertAccountAtomic,
} from "../store/credentials.ts";
import { ipcRequest } from "./ipc-client.ts";

export interface LoginOptions {
  config: WxclawConfig;
  account?: string;
  setDefault?: boolean;
  timeoutSec?: number;
  json?: boolean;
  /** Optional custom PIN reader for automated tests */
  promptVerifyCode?: () => Promise<string>;
}

export interface LoginResult {
  ok: boolean;
  status: "confirmed" | "binded_redirect" | "timeout" | "failed";
  account?: string;
  is_default?: boolean;
  ilink_bot_id?: string;
  ilink_user_id?: string;
  baseurl?: string;
  qr_png_path?: string;
  qr_alias_png_path?: string;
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
  primaryPngPath: string;
  aliasPngPath?: string;
  accountLabel?: string;
  jsonMode: boolean;
  refreshIndex: number;
}): Promise<void> {
  await QRCode.toFile(params.primaryPngPath, params.qrContent, {
    type: "png",
    width: 360,
    margin: 2,
    errorCorrectionLevel: "M",
  });

  if (params.aliasPngPath && params.aliasPngPath !== params.primaryPngPath) {
    await fs.copyFile(params.primaryPngPath, params.aliasPngPath);
  }

  if (!params.jsonMode) {
    const ascii = await QRCode.toString(params.qrContent, { type: "terminal", small: true });
    console.log("");
    const acctNote = params.accountLabel ? ` (account: ${params.accountLabel})` : "";
    if (params.refreshIndex > 1) {
      console.log(`QR code refreshed (${params.refreshIndex}/${MAX_QR_REFRESHES})${acctNote}. Scan with WeChat:`);
    } else {
      console.log(`Scan this QR code with WeChat to bind ClawBot${acctNote}:`);
    }
    console.log(ascii);
    console.log(`QR URL: ${params.qrContent}`);
    if (params.aliasPngPath && params.aliasPngPath !== params.primaryPngPath) {
      console.log(`QR PNG: ${params.aliasPngPath} (also copied to ${params.primaryPngPath})`);
    } else {
      console.log(`QR PNG: ${params.primaryPngPath}`);
    }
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
 * Interactive multi-account QR login aligned with iLink 3.0 protocol (handles all 8 QR poll statuses).
 */
export async function runQrLogin(opts: LoginOptions): Promise<LoginResult> {
  const { config } = opts;
  const timeoutSec = Math.max(10, opts.timeoutSec ?? 180);
  const deadlineMs = Date.now() + timeoutSec * 1000;
  const jsonMode = Boolean(opts.json);
  const readPin = opts.promptVerifyCode ?? promptPinFromTerminal;

  const requestedAlias = opts.account?.trim() ? sanitizeAlias(opts.account) : undefined;
  const aliasPngPath = requestedAlias
    ? path.join(config.stateDir, `login-qr-${requestedAlias}.png`)
    : undefined;

  await ensureStateDir(config.stateDir);
  const localTokenList = getAllLocalTokenListSync(
    config.accountsPath,
    config.credentialsPath,
    requestedAlias,
  );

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
    primaryPngPath: config.loginQrPngPath,
    aliasPngPath,
    accountLabel: requestedAlias,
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
          account: requestedAlias,
          qr_png_path: config.loginQrPngPath,
          ...(aliasPngPath ? { qr_alias_png_path: aliasPngPath } : {}),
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
          account: requestedAlias,
          qr_png_path: config.loginQrPngPath,
          ...(aliasPngPath ? { qr_alias_png_path: aliasPngPath } : {}),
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
        primaryPngPath: config.loginQrPngPath,
        aliasPngPath,
        accountLabel: requestedAlias,
        jsonMode,
        refreshIndex: refreshCount,
      });
      continue;
    }

    if (st === "binded_redirect") {
      const accounts = loadAccountsSync(config.accountsPath, config.credentialsPath);
      const matched =
        (requestedAlias ? accounts.find((a) => a.alias === requestedAlias) : undefined) ??
        accounts.find((a) => a.is_default) ??
        accounts[0];
      const reloaded = await notifyDaemonReload(config.socketPath);
      return {
        ok: true,
        status: "binded_redirect",
        account: matched?.alias ?? requestedAlias,
        is_default: matched?.is_default,
        ilink_bot_id: matched?.ilink_bot_id,
        ilink_user_id: matched?.ilink_user_id,
        baseurl: matched?.baseurl,
        qr_png_path: config.loginQrPngPath,
        ...(aliasPngPath ? { qr_alias_png_path: aliasPngPath } : {}),
        daemon_reloaded: reloaded,
      };
    }

    if (st === "confirmed") {
      if (!statusResp.bot_token || !statusResp.ilink_bot_id) {
        return {
          ok: false,
          status: "failed",
          account: requestedAlias,
          qr_png_path: config.loginQrPngPath,
          ...(aliasPngPath ? { qr_alias_png_path: aliasPngPath } : {}),
          error: "Server returned confirmed status without bot_token or ilink_bot_id",
        };
      }

      const saved = await upsertAccountAtomic({
        accountsPath: config.accountsPath,
        legacyCredentialsPath: config.credentialsPath,
        alias: requestedAlias,
        setDefault: Boolean(opts.setDefault),
        creds: {
          bot_token: statusResp.bot_token,
          ilink_bot_id: statusResp.ilink_bot_id,
          baseurl: statusResp.baseurl?.trim() || config.apiBaseUrl,
          ilink_user_id: statusResp.ilink_user_id?.trim() || "",
        },
      });

      const finalAliasPngPath = path.join(config.stateDir, `login-qr-${saved.alias}.png`);
      if (finalAliasPngPath !== config.loginQrPngPath) {
        try {
          await fs.copyFile(config.loginQrPngPath, finalAliasPngPath);
        } catch {
          // Non-fatal
        }
      }

      const reloaded = await notifyDaemonReload(config.socketPath);

      return {
        ok: true,
        status: "confirmed",
        account: saved.alias,
        is_default: saved.is_default,
        ilink_bot_id: saved.ilink_bot_id,
        ilink_user_id: saved.ilink_user_id,
        baseurl: saved.baseurl,
        qr_png_path: config.loginQrPngPath,
        qr_alias_png_path: finalAliasPngPath,
        daemon_reloaded: reloaded,
      };
    }
  }

  return {
    ok: false,
    status: "timeout",
    account: requestedAlias,
    qr_png_path: config.loginQrPngPath,
    ...(aliasPngPath ? { qr_alias_png_path: aliasPngPath } : {}),
    error: `Login timed out after ${timeoutSec}s waiting for QR scan/confirmation.`,
  };
}
