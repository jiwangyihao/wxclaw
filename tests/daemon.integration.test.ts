import { afterEach, describe, expect, test } from "bun:test";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ipcRequest, ipcWatchStream } from "../src/cli/ipc-client.ts";
import { runQrLogin } from "../src/cli/login.ts";
import { loadConfig } from "../src/config.ts";
import {
  WxclawDaemon,
  type AccountStatusPayload,
  type DaemonStatusPayload,
  type SendResponsePayload,
} from "../src/daemon/daemon.ts";
import { decryptAesEcb, encodeAesKeyForWire, encryptAesEcb, parseAesKey, sha256Hex } from "../src/protocol/crypto.ts";
import { MessageItemType, MessageType, UploadMediaType } from "../src/protocol/types.ts";
import { upsertAccountAtomic } from "../src/store/credentials.ts";
import type { FileEntry, MessageRecord } from "../src/store/db.ts";

interface TokenBehavior {
  pendingInboundBatches: Array<{ msgs?: any[]; buf?: string; errcode?: number; ret?: number; errmsg?: string }>;
  getUpdatesCount: number;
  sendResponseMode: "ok" | "silent_drop" | "ret_minus_2";
  receivedSendCalls: Array<{ headers: Record<string, string>; body: any }>;
}

interface MockContext {
  server: ReturnType<typeof Bun.serve>;
  baseUrl: string;
  cdnBaseUrl: string;
  stateDir: string;
  daemon: WxclawDaemon;
  receivedSendCalls: Array<{ token: string; headers: Record<string, string>; body: any }>;
  uploadedBlobs: Map<string, { ciphertext: Buffer; aeskeyHex: string; mediaType: number; rawsize: number }>;
  tokenState: Map<string, TokenBehavior>;
  qrPollQueue: Array<Record<string, unknown>>;
  nextSendMsgIdCounter: bigint;
  cdnDownloadBlobs: Map<string, Buffer>;
  getTokenState(token: string): TokenBehavior;
}

const activeContexts: MockContext[] = [];

async function createMockEnv(opts?: {
  rateLimitMax?: number;
  rateLimitUrgentReserve?: number;
  windowMs?: number;
  pushHttpEnable?: boolean;
  pushHttpHosts?: string[];
  pushHttpPort?: number;
  pushHttpAllowPublicBind?: boolean;
}): Promise<MockContext> {
  const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), "wxclaw-e2e-"));
  const receivedSendCalls: MockContext["receivedSendCalls"] = [];
  const uploadedBlobs: MockContext["uploadedBlobs"] = new Map();
  const tokenState = new Map<string, TokenBehavior>();
  const cdnDownloadBlobs = new Map<string, Buffer>();
  const uploadMetaByParam = new Map<string, { aeskeyHex: string; mediaType: number; rawsize: number }>();

  function getTokenState(token: string): TokenBehavior {
    let st = tokenState.get(token);
    if (!st) {
      st = {
        pendingInboundBatches: [],
        getUpdatesCount: 0,
        sendResponseMode: "ok",
        receivedSendCalls: [],
      };
      tokenState.set(token, st);
    }
    return st;
  }

  function extractBearer(req: Request): string {
    const auth = req.headers.get("authorization") ?? "";
    return auth.replace(/^Bearer\s+/i, "").trim();
  }

  const ctx: Partial<MockContext> = {
    stateDir,
    receivedSendCalls,
    uploadedBlobs,
    tokenState,
    qrPollQueue: [],
    nextSendMsgIdCounter: 9223372036854775000n,
    cdnDownloadBlobs,
    getTokenState,
  };

  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const pathname = url.pathname;
      const token = extractBearer(req);

      if (pathname === "/ilink/bot/get_bot_qrcode") {
        return Response.json({
          qrcode: `mock-qr-${Date.now()}`,
          qrcode_img_content: `https://weixin.qq.com/x/mock-qr-${Date.now()}`,
        });
      }

      if (pathname === "/ilink/bot/get_qrcode_status") {
        const next = ctx.qrPollQueue && ctx.qrPollQueue.length > 0 ? ctx.qrPollQueue.shift()! : { status: "wait" };
        return Response.json(next);
      }

      if (pathname === "/ilink/bot/msg/notifystart" || pathname === "/ilink/bot/msg/notifystop") {
        return Response.json({ ret: 0, errmsg: "" });
      }

      if (pathname === "/ilink/bot/getupdates") {
        const st = getTokenState(token);
        st.getUpdatesCount += 1;
        const batch = st.pendingInboundBatches.shift();
        if (!batch) {
          await new Promise((r) => setTimeout(r, 40));
          return Response.json({ ret: 0, msgs: [], get_updates_buf: "" });
        }
        if (batch.errcode !== undefined) {
          return Response.json({ ret: batch.ret ?? 0, errcode: batch.errcode, errmsg: batch.errmsg ?? "err" });
        }
        const rawJson = `{"ret":0,"get_updates_buf":${JSON.stringify(batch.buf ?? "buf-1")},"msgs":[${(batch.msgs ?? [])
          .map((m) => (typeof m === "string" ? m : JSON.stringify(m)))
          .join(",")}]}`;
        return new Response(rawJson, { headers: { "Content-Type": "application/json" } });
      }

      if (pathname === "/ilink/bot/getuploadurl") {
        const body = (await req.json()) as {
          filekey: string;
          aeskey: string;
          media_type: number;
          rawsize: number;
        };
        const uploadParam = `up-${body.filekey}`;
        uploadMetaByParam.set(uploadParam, {
          aeskeyHex: body.aeskey,
          mediaType: body.media_type,
          rawsize: body.rawsize,
        });
        return Response.json({
          upload_param: uploadParam,
          upload_full_url: `${ctx.cdnBaseUrl}/upload?encrypted_query_param=${encodeURIComponent(uploadParam)}&filekey=${encodeURIComponent(body.filekey)}`,
        });
      }

      if (pathname === "/c2c/upload") {
        const upParam = url.searchParams.get("encrypted_query_param") ?? "";
        const meta = uploadMetaByParam.get(upParam);
        const ciphertext = Buffer.from(await req.arrayBuffer());
        const downloadParam = `dl-${upParam}`;
        if (meta) {
          uploadedBlobs.set(downloadParam, { ciphertext, ...meta });
        }
        return new Response("ok", {
          status: 200,
          headers: { "x-encrypted-param": downloadParam },
        });
      }

      if (pathname === "/c2c/download") {
        const dlParam = url.searchParams.get("encrypted_query_param") ?? "";
        const blob = cdnDownloadBlobs.get(dlParam);
        if (!blob) return new Response("not found", { status: 404 });
        return new Response(new Uint8Array(blob), { status: 200 });
      }

      if (pathname === "/ilink/bot/sendmessage") {
        const body = await req.json();
        const hdrs: Record<string, string> = {};
        req.headers.forEach((v, k) => {
          hdrs[k.toLowerCase()] = v;
        });
        const st = getTokenState(token);
        st.receivedSendCalls.push({ headers: hdrs, body });
        receivedSendCalls.push({ token, headers: hdrs, body });

        if (st.sendResponseMode === "silent_drop") {
          return new Response('{"ret":0,"errmsg":""}', {
            headers: { "Content-Type": "application/json" },
          });
        }
        if (st.sendResponseMode === "ret_minus_2") {
          return new Response('{"ret":-2,"errmsg":"rate limit"}', {
            headers: { "Content-Type": "application/json" },
          });
        }

        ctx.nextSendMsgIdCounter = (ctx.nextSendMsgIdCounter ?? 9223372036854775000n) + 1n;
        const rawResp = `{"ret":0,"errmsg":"","message_id":${ctx.nextSendMsgIdCounter.toString()}}`;
        return new Response(rawResp, { headers: { "Content-Type": "application/json" } });
      }

      return new Response("Not Found", { status: 404 });
    },
  });

  const baseUrl = `http://127.0.0.1:${server.port}`;
  const cdnBaseUrl = `${baseUrl}/c2c`;
  ctx.server = server;
  ctx.baseUrl = baseUrl;
  ctx.cdnBaseUrl = cdnBaseUrl;

  const config = loadConfig({
    stateDir,
    apiBaseUrl: baseUrl,
    cdnBaseUrl,
    rateLimitMax: opts?.rateLimitMax ?? 5,
    ...(opts?.rateLimitUrgentReserve !== undefined
      ? { rateLimitUrgentReserve: opts.rateLimitUrgentReserve }
      : {}),
    rateLimitWindowMs: opts?.windowMs ?? 300_000,
    minSendIntervalMs: 0,
    pollTimeoutMs: 2_000,
    pushHttpEnable: opts?.pushHttpEnable ?? true,
    pushHttpHosts: opts?.pushHttpHosts ?? ["127.0.0.1"],
    pushHttpPort: opts?.pushHttpPort ?? 0,
    pushHttpAllowPublicBind: opts?.pushHttpAllowPublicBind ?? false,
  });

  const daemon = new WxclawDaemon(config, { log: () => {} });
  await daemon.start();
  ctx.daemon = daemon;

  const fullCtx = ctx as MockContext;
  activeContexts.push(fullCtx);
  return fullCtx;
}

afterEach(async () => {
  while (activeContexts.length > 0) {
    const ctx = activeContexts.pop()!;
    await ctx.daemon.stop();
    ctx.server.stop(true);
    fs.rmSync(ctx.stateDir, { recursive: true, force: true });
  }
});

async function waitUntil(cond: () => boolean | Promise<boolean>, timeoutMs = 4_000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await cond()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe("wxclaw end-to-end daemon + protocol integration", () => {
  test("login flow -> daemon reload -> inbound decryption -> multi-agent IPC -> outbound split & CDN upload", async () => {
    const env = await createMockEnv({ rateLimitMax: 10 });

    const st0 = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(st0.status).toBe(200);
    expect(st0.data.state).toBe("awaiting_login");
    expect(st0.data.bound).toBe(false);
    expect(st0.data.accounts_count).toBe(0);

    env.qrPollQueue = [
      { status: "wait" },
      { status: "need_verifycode" },
      { status: "scaned" },
      {
        status: "confirmed",
        bot_token: "super-secret-bot-token-xyz",
        ilink_bot_id: "bot001@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "owner@im.wechat",
      },
    ];

    let pinRequested = false;
    const loginRes = await runQrLogin({
      config: env.daemon.config,
      account: "main",
      timeoutSec: 15,
      json: true,
      promptVerifyCode: async () => {
        pinRequested = true;
        return "4829";
      },
    });
    expect(pinRequested).toBe(true);
    expect(loginRes.ok).toBe(true);
    expect(loginRes.status).toBe("confirmed");
    expect(loginRes.account).toBe("main");
    expect(loginRes.is_default).toBe(true);
    expect(loginRes.daemon_reloaded).toBe(true);
    expect(fs.existsSync(env.daemon.config.loginQrPngPath)).toBe(true);
    expect(fs.existsSync(path.join(env.stateDir, "login-qr-main.png"))).toBe(true);
    const pngHeader = fs.readFileSync(env.daemon.config.loginQrPngPath).subarray(0, 4);
    expect(pngHeader.equals(Buffer.from([0x89, 0x50, 0x4e, 0x47]))).toBe(true);
    expect(fs.statSync(env.daemon.config.accountsPath).mode & 0o777).toBe(0o600);

    const st1 = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(st1.data.state).toBe("running");
    expect(st1.data.bound).toBe(true);
    expect(st1.data.default_account).toBe("main");
    expect(st1.data.ilink_bot_id).toBe("bot001@im.bot");
    expect(JSON.stringify(st1.data)).not.toContain("super-secret-bot-token-xyz");

    const imgKey = crypto.randomBytes(16);
    const imgPlain = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.from("fake-png-data")]);
    env.cdnDownloadBlobs.set("img-dl-1", encryptAesEcb(imgPlain, imgKey));

    const fileKey = crypto.randomBytes(16);
    const filePlain = Buffer.from("%PDF-1.7\nQuarterly report plaintext body\n", "utf-8");
    env.cdnDownloadBlobs.set("file-dl-1", encryptAesEcb(filePlain, fileKey));

    const voiceKey = crypto.randomBytes(16);
    const voicePlain = Buffer.from("#!SILK_V3_mock_audio_bytes", "utf-8");
    env.cdnDownloadBlobs.set("voice-dl-1", encryptAesEcb(voicePlain, voiceKey));

    const watchReceived: MessageRecord[] = [];
    const watchAbort = new AbortController();
    const watchTask = ipcWatchStream({
      socketPath: env.daemon.config.socketPath,
      signal: watchAbort.signal,
      onLine: (line) => watchReceived.push(JSON.parse(line) as MessageRecord),
    });
    await new Promise((r) => setTimeout(r, 50));

    env.getTokenState("super-secret-bot-token-xyz").pendingInboundBatches.push({
      buf: "cursor-batch-1",
      msgs: [
        `{"message_id":9223372036854775807,"from_user_id":"owner@im.wechat","message_type":${MessageType.USER},"create_time_ms":${Date.now()},"context_token":"ctx-secret-live-001","item_list":[{"type":${MessageItemType.TEXT},"text_item":{"text":"Hello from WeChat!"}}]}`,
        JSON.stringify({
          message_id: "9223372036854775808",
          from_user_id: "owner@im.wechat",
          message_type: MessageType.USER,
          create_time_ms: Date.now(),
          context_token: "ctx-secret-live-001",
          item_list: [
            {
              type: MessageItemType.IMAGE,
              image_item: {
                aeskey: imgKey.toString("hex"),
                media: { encrypt_query_param: "img-dl-1", encrypt_type: 1 },
              },
            },
            {
              type: MessageItemType.FILE,
              file_item: {
                file_name: "../../evil/Q4 Report.pdf",
                len: String(filePlain.length),
                media: {
                  encrypt_query_param: "file-dl-1",
                  aes_key: fileKey.toString("base64"),
                  encrypt_type: 1,
                },
              },
            },
          ],
        }),
        JSON.stringify({
          message_id: "9223372036854775809",
          from_user_id: "owner@im.wechat",
          message_type: MessageType.USER,
          create_time_ms: Date.now(),
          context_token: "ctx-secret-live-001",
          item_list: [
            {
              type: MessageItemType.VOICE,
              voice_item: {
                text: "Voice transcript text preserved",
                media: {
                  encrypt_query_param: "voice-dl-1",
                  aes_key: encodeAesKeyForWire(voiceKey),
                  encrypt_type: 1,
                },
              },
              ref_msg: {
                svr_id: "9223372036854775807",
              },
            },
          ],
        }),
      ],
    });

    await waitUntil(() => env.daemon.store.getStats().inbound_count === 3);
    await waitUntil(() => watchReceived.length === 3);
    watchAbort.abort();
    await watchTask;

    const read1 = await ipcRequest<{ ok: boolean; message: MessageRecord }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/read/9223372036854775807",
    });
    expect(read1.status).toBe(200);
    expect(read1.data.message.account).toBe("main");
    expect(read1.data.message.server_msg_id).toBe("9223372036854775807");

    const read3 = await ipcRequest<{ ok: boolean; message: MessageRecord }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/read/9223372036854775809",
    });
    expect(read3.data.message.text).toBe("Voice transcript text preserved");
    expect(read3.data.message.quote_text).toBe("Hello from WeChat!");

    const filesResp = await ipcRequest<{ ok: boolean; files: FileEntry[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/files",
    });
    expect(filesResp.data.files).toHaveLength(3);

    const pdfEntry = filesResp.data.files.find((f) => f.kind === "file")!;
    expect(pdfEntry.account).toBe("main");
    expect(pdfEntry.local_path.startsWith(path.join(env.daemon.config.inboxDir, "main"))).toBe(true);
    expect(fs.readFileSync(pdfEntry.local_path).equals(filePlain)).toBe(true);
    expect(pdfEntry.sha256).toBe(sha256Hex(filePlain));

    const outPdf = path.join(env.stateDir, "summary.pdf");
    const outPng = path.join(env.stateDir, "plot.png");
    const outPdfBytes = Buffer.from("%PDF-1.7\nOutbound report payload 12345\n", "utf-8");
    const outPngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4]);
    fs.writeFileSync(outPdf, outPdfBytes);
    fs.writeFileSync(outPng, outPngBytes);

    const sendRes = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: {
        text: "Analysis complete, see files.",
        files: [outPdf, outPng],
        agent: "omp-m1",
      },
    });

    expect(sendRes.status).toBe(200);
    expect(sendRes.data.ok).toBe(true);
    expect(sendRes.data.account).toBe("main");
    expect(sendRes.data.peer_id).toBe("owner@im.wechat");
    expect(sendRes.data.items_sent).toHaveLength(3);
    expect(env.receivedSendCalls).toHaveLength(3);

    const pdfItem = env.receivedSendCalls[1].body.msg.item_list[0];
    expect(pdfItem.type).toBe(MessageItemType.FILE);
    const pdfBlob = env.uploadedBlobs.get(pdfItem.file_item.media.encrypt_query_param)!;
    expect(pdfBlob.mediaType).toBe(UploadMediaType.FILE);
    expect(decryptAesEcb(pdfBlob.ciphertext, parseAesKey(pdfItem.file_item.media.aes_key)).equals(outPdfBytes)).toBe(true);

    const imgItem = env.receivedSendCalls[2].body.msg.item_list[0];
    expect(imgItem.type).toBe(MessageItemType.IMAGE);
    const imgBlob = env.uploadedBlobs.get(imgItem.image_item.media.encrypt_query_param)!;
    expect(imgBlob.mediaType).toBe(UploadMediaType.IMAGE);
    expect(decryptAesEcb(imgBlob.ciphertext, parseAesKey(imgItem.image_item.media.aes_key)).equals(outPngBytes)).toBe(true);
  });

  test("multi-account concurrent polling, unified vs filtered inbox, smart send routing, isolated rate limits & circuit breakers, account default/remove", async () => {
    const env = await createMockEnv({ rateLimitMax: 2, windowMs: 300_000 });

    // 1. Bind FIRST account ('main') via QR login
    env.qrPollQueue = [
      {
        status: "confirmed",
        bot_token: "tok-main",
        ilink_bot_id: "bot-main@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "owner-main@im.wechat",
      },
    ];
    const loginMain = await runQrLogin({ config: env.daemon.config, account: "main", json: true });
    expect(loginMain.ok).toBe(true);
    expect(loginMain.account).toBe("main");
    expect(loginMain.is_default).toBe(true);

    // 2. Bind SECOND account ('work') via QR login WITHOUT clobbering 'main'
    env.qrPollQueue = [
      {
        status: "confirmed",
        bot_token: "tok-work",
        ilink_bot_id: "bot-work@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "owner-work@im.wechat",
      },
    ];
    const loginWork = await runQrLogin({ config: env.daemon.config, account: "work", json: true });
    expect(loginWork.ok).toBe(true);
    expect(loginWork.account).toBe("work");
    expect(loginWork.is_default).toBe(false);
    expect(fs.existsSync(path.join(env.stateDir, "login-qr-work.png"))).toBe(true);

    // Verify GET /v1/accounts shows both accounts concurrently running
    const acctsRes = await ipcRequest<{
      ok: boolean;
      default_account: string;
      accounts: AccountStatusPayload[];
    }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/accounts",
    });
    expect(acctsRes.data.default_account).toBe("main");
    expect(acctsRes.data.accounts.map((a) => a.alias)).toEqual(["main", "work"]);
    expect(acctsRes.data.accounts.every((a) => a.state === "running")).toBe(true);

    // 3. Push inbound messages concurrently to BOTH bots (including same peer talking to both bots!)
    const watchWorkOnly: MessageRecord[] = [];
    const watchAbort = new AbortController();
    const watchTask = ipcWatchStream({
      socketPath: env.daemon.config.socketPath,
      account: "work",
      signal: watchAbort.signal,
      onLine: (line) => watchWorkOnly.push(JSON.parse(line) as MessageRecord),
    });
    await new Promise((r) => setTimeout(r, 50));

    env.getTokenState("tok-main").pendingInboundBatches.push({
      buf: "main-buf-1",
      msgs: [
        JSON.stringify({
          message_id: "1000001",
          from_user_id: "shared-peer@im.wechat",
          message_type: MessageType.USER,
          create_time_ms: Date.now(),
          context_token: "ctx-shared-on-main",
          item_list: [{ type: MessageItemType.TEXT, text_item: { text: "hi main bot" } }],
        }),
      ],
    });

    env.getTokenState("tok-work").pendingInboundBatches.push({
      buf: "work-buf-1",
      msgs: [
        JSON.stringify({
          message_id: "1000001", // Intentionally same server_msg_id on different bot!
          from_user_id: "shared-peer@im.wechat",
          message_type: MessageType.USER,
          create_time_ms: Date.now(),
          context_token: "ctx-shared-on-work",
          item_list: [{ type: MessageItemType.TEXT, text_item: { text: "hi work bot" } }],
        }),
        JSON.stringify({
          message_id: "2000002",
          from_user_id: "work-only-peer@im.wechat",
          message_type: MessageType.USER,
          create_time_ms: Date.now(),
          context_token: "ctx-work-only",
          item_list: [{ type: MessageItemType.TEXT, text_item: { text: "work exclusive" } }],
        }),
      ],
    });

    await waitUntil(() => env.daemon.store.getStats().inbound_count === 3);
    await waitUntil(() => watchWorkOnly.length === 2);
    watchAbort.abort();
    await watchTask;
    expect(watchWorkOnly.every((m) => m.account === "work")).toBe(true);

    // Verify independent get_updates_buf persisted per account
    expect(env.daemon.store.getUpdatesBuf("main")).toBe("main-buf-1");
    expect(env.daemon.store.getUpdatesBuf("work")).toBe("work-buf-1");

    // 4. Unified inbox vs --account filtered inbox
    const unifiedInbox = await ipcRequest<{ ok: boolean; messages: MessageRecord[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/inbox",
    });
    expect(unifiedInbox.data.messages).toHaveLength(3);

    const mainInbox = await ipcRequest<{ ok: boolean; messages: MessageRecord[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/inbox?account=main",
    });
    expect(mainInbox.data.messages).toHaveLength(1);
    expect(mainInbox.data.messages[0].text).toBe("hi main bot");

    const workInbox = await ipcRequest<{ ok: boolean; messages: MessageRecord[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/inbox?account=work",
    });
    expect(workInbox.data.messages).toHaveLength(2);

    // 5. Smart send routing:
    // 5a. --to work-only-peer WITHOUT --account auto-selects 'work' (only account with context_token for it!)
    const autoWorkSend = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { to: "work-only-peer@im.wechat", text: "auto-routed to work", agent: "m1" },
    });
    expect(autoWorkSend.status).toBe(200);
    expect(autoWorkSend.data.account).toBe("work");
    expect(env.getTokenState("tok-work").receivedSendCalls).toHaveLength(1);
    expect(env.getTokenState("tok-work").receivedSendCalls[0].body.msg.context_token).toBe("ctx-work-only");

    // 5b. --to shared-peer WITHOUT --account uses default account ('main')
    const sharedDefaultSend = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { to: "shared-peer@im.wechat", text: "via default main", agent: "m1" },
    });
    expect(sharedDefaultSend.status).toBe(200);
    expect(sharedDefaultSend.data.account).toBe("main");
    expect(env.getTokenState("tok-main").receivedSendCalls[0].body.msg.context_token).toBe("ctx-shared-on-main");

    // 5c. Switch default account to 'work' -> now --to shared-peer routes through 'work'!
    const setDefRes = await ipcRequest<{ ok: boolean; default_account: string }>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/accounts/default",
      body: { alias: "work" },
    });
    expect(setDefRes.status).toBe(200);
    expect(setDefRes.data.default_account).toBe("work");

    const sharedNewDefaultSend = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { to: "shared-peer@im.wechat", text: "via new default work", agent: "m2" },
    });
    expect(sharedNewDefaultSend.status).toBe(200);
    expect(sharedNewDefaultSend.data.account).toBe("work");
    expect(env.getTokenState("tok-work").receivedSendCalls[1].body.msg.context_token).toBe("ctx-shared-on-work");

    // 6. Isolated per-account rate limit (rateLimitMax=2):
    // 'work' already sent 2 messages -> 3rd send on 'work' is rate-limited (429),
    // while 'main' only sent 1 -> 'main' STILL succeeds!
    const workRateLimited = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { account: "work", to: "shared-peer@im.wechat", text: "3rd on work", agent: "m2" },
    });
    expect(workRateLimited.status).toBe(429);
    expect(workRateLimited.data.error_code).toBe("rate_limited");
    expect(workRateLimited.data.account).toBe("work");

    // 7. Isolated per-account circuit breaker:
    // Trip 'main' with silent_drop -> 'main' is tripped (0 retries), 'work' state stays 'running'!
    env.getTokenState("tok-main").sendResponseMode = "silent_drop";
    const mainSilentDrop = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { account: "main", to: "shared-peer@im.wechat", text: "trigger drop on main", agent: "m3" },
    });
    expect(mainSilentDrop.status).toBe(503);
    expect(mainSilentDrop.data.error_code).toBe("risk_control_tripped");
    expect(mainSilentDrop.data.account).toBe("main");
    expect(env.getTokenState("tok-main").receivedSendCalls).toHaveLength(2); // 1 prior + 1 drop, ZERO retries

    const stMain = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status?account=main",
    });
    expect(stMain.data.state).toBe("risk_control_tripped");

    const stWork = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status?account=work",
    });
    expect(stWork.data.state).toBe("running");

    // Reset circuit breaker for 'main' only
    const cbReset = await ipcRequest<{ ok: boolean; account: string; state: string }>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/circuit-reset",
      body: { account: "main" },
    });
    expect(cbReset.status).toBe(200);
    expect(cbReset.data.account).toBe("main");
    expect(cbReset.data.state).toBe("running");

    // 8. Remove 'work' account -> poller stops, 'main' promoted back to default, historical messages preserved!
    const rmRes = await ipcRequest<{ ok: boolean; removed: string; default_account: string; accounts: AccountStatusPayload[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/accounts/remove",
      body: { alias: "work" },
    });
    expect(rmRes.status).toBe(200);
    expect(rmRes.data.removed).toBe("work");
    expect(rmRes.data.default_account).toBe("main");
    expect(rmRes.data.accounts.map((a) => a.alias)).toEqual(["main"]);

    // Verify work's poller actually stopped
    const workPollsAtRemoval = env.getTokenState("tok-work").getUpdatesCount;
    await new Promise((r) => setTimeout(r, 150));
    expect(env.getTokenState("tok-work").getUpdatesCount).toBe(workPollsAtRemoval);

    // Historical messages from 'work' remain queryable in SQLite
    const workHistory = await ipcRequest<{ ok: boolean; messages: MessageRecord[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/inbox?account=work",
    });
    expect(workHistory.data.messages).toHaveLength(2);
  });

  test("errcode -14 transitions only the affected account to session_expired without hammering getupdates", async () => {
    const env = await createMockEnv();
    await upsertAccountAtomic({
      accountsPath: env.daemon.config.accountsPath,
      alias: "main",
      creds: {
        bot_token: "tok-expired",
        ilink_bot_id: "bot-exp@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
      },
    });
    await upsertAccountAtomic({
      accountsPath: env.daemon.config.accountsPath,
      alias: "healthy",
      creds: {
        bot_token: "tok-healthy",
        ilink_bot_id: "bot-ok@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u2@im.wechat",
      },
    });
    env.getTokenState("tok-expired").pendingInboundBatches.push({
      ret: 0,
      errcode: -14,
      errmsg: "session timeout",
    });
    await env.daemon.reloadCredentials();

    await waitUntil(async () => {
      const st = await ipcRequest<DaemonStatusPayload>({
        socketPath: env.daemon.config.socketPath,
        method: "GET",
        path: "/v1/status?account=main",
      });
      return st.data.state === "session_expired";
    });

    const stHealthy = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status?account=healthy",
    });
    expect(stHealthy.data.state).toBe("running");

    const pollsAtExpiry = env.getTokenState("tok-expired").getUpdatesCount;
    await new Promise((r) => setTimeout(r, 200));
    expect(env.getTokenState("tok-expired").getUpdatesCount).toBe(pollsAtExpiry);
  });

  test("rejects outbound send when 24h context window is expired without calling upstream", async () => {
    const env = await createMockEnv();
    await upsertAccountAtomic({
      accountsPath: env.daemon.config.accountsPath,
      alias: "main",
      creds: {
        bot_token: "tok-win",
        ilink_bot_id: "bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
      },
    });
    await env.daemon.reloadCredentials();
    env.daemon.store.upsertPeerInbound("main", "u1@im.wechat", "ctx-old", Date.now() - 25 * 3600 * 1000);

    const res = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { text: "too late", agent: "cron" },
    });
    expect(res.status).toBe(400);
    expect(res.data.ok).toBe(false);
    expect(res.data.error_code).toBe("window_expired");
    expect(env.receivedSendCalls).toHaveLength(0);
  });

  test("QR login handles expired refresh and binded_redirect cleanly", async () => {
    const env = await createMockEnv();
    env.qrPollQueue = [{ status: "expired" }, { status: "binded_redirect" }];
    const res = await runQrLogin({
      config: env.daemon.config,
      account: "main",
      timeoutSec: 10,
      json: true,
    });
    expect(res.ok).toBe(true);
    expect(res.status).toBe("binded_redirect");
  });

  test("auto-derives aliases on login without --account, handles --default, ambiguous_account send, and circuit-reset --all", async () => {
    const env = await createMockEnv({ rateLimitMax: 5 });

    // 1. First login without --account -> auto-alias 'main' + default=true
    env.qrPollQueue = [
      {
        status: "confirmed",
        bot_token: "tok-a",
        ilink_bot_id: "alpha_bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "ua@im.wechat",
      },
    ];
    const r1 = await runQrLogin({ config: env.daemon.config, json: true });
    expect(r1.ok).toBe(true);
    expect(r1.account).toBe("main");
    expect(r1.is_default).toBe(true);

    // 2. Second login without --account -> auto-alias 'beta_bot' + default=false
    env.qrPollQueue = [
      {
        status: "confirmed",
        bot_token: "tok-b",
        ilink_bot_id: "beta_bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "ub@im.wechat",
      },
    ];
    const r2 = await runQrLogin({ config: env.daemon.config, json: true });
    expect(r2.ok).toBe(true);
    expect(r2.account).toBe("beta_bot");
    expect(r2.is_default).toBe(false);

    // 3. Third login with --default -> promotes 'gamma' to default
    env.qrPollQueue = [
      {
        status: "confirmed",
        bot_token: "tok-c",
        ilink_bot_id: "gamma_bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "uc@im.wechat",
      },
    ];
    const r3 = await runQrLogin({ config: env.daemon.config, account: "gamma", setDefault: true, json: true });
    expect(r3.ok).toBe(true);
    expect(r3.account).toBe("gamma");
    expect(r3.is_default).toBe(true);

    // 4. Both non-default accounts ('main' and 'beta_bot') have active context_token for 'peerX',
    // while default ('gamma') does NOT -> omitting --account returns explicit ambiguous_account error!
    env.daemon.store.upsertPeerInbound("main", "peerX@im.wechat", "ctx-a", Date.now());
    env.daemon.store.upsertPeerInbound("beta_bot", "peerX@im.wechat", "ctx-b", Date.now());

    const ambig = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { to: "peerX@im.wechat", text: "which bot?", agent: "m1" },
    });
    expect(ambig.status).toBe(400);
    expect(ambig.data.error_code).toBe("ambiguous_account");

    // 5. Trip circuit breakers on BOTH 'main' and 'beta_bot', then reset both with { all: true }
    env.getTokenState("tok-a").sendResponseMode = "silent_drop";
    env.getTokenState("tok-b").sendResponseMode = "silent_drop";
    const dropA = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { account: "main", to: "peerX@im.wechat", text: "drop-a", agent: "m1" },
    });
    const dropB = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { account: "beta_bot", to: "peerX@im.wechat", text: "drop-b", agent: "m1" },
    });
    expect(dropA.data.error_code).toBe("risk_control_tripped");
    expect(dropB.data.error_code).toBe("risk_control_tripped");

    const resetAll = await ipcRequest<{ ok: boolean; reset_accounts: string[]; state: string }>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/circuit-reset",
      body: { all: true },
    });
    expect(resetAll.status).toBe(200);
    expect(resetAll.data.ok).toBe(true);
    expect(resetAll.data.reset_accounts.sort()).toEqual(["beta_bot", "gamma", "main"]);
    expect(resetAll.data.state).toBe("running");
  });
});
