import { afterEach, describe, expect, test } from "bun:test";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ipcRequest, ipcWatchStream } from "../src/cli/ipc-client.ts";
import { runQrLogin } from "../src/cli/login.ts";
import { loadConfig } from "../src/config.ts";
import { WxclawDaemon, type DaemonStatusPayload, type SendResponsePayload } from "../src/daemon/daemon.ts";
import { decryptAesEcb, encodeAesKeyForWire, encryptAesEcb, parseAesKey, sha256Hex } from "../src/protocol/crypto.ts";
import { MessageItemType, MessageType, UploadMediaType } from "../src/protocol/types.ts";
import type { FileEntry, MessageRecord } from "../src/store/db.ts";

interface MockContext {
  server: ReturnType<typeof Bun.serve>;
  baseUrl: string;
  cdnBaseUrl: string;
  stateDir: string;
  daemon: WxclawDaemon;
  receivedSendCalls: Array<{ headers: Record<string, string>; body: any }>;
  uploadedBlobs: Map<string, { ciphertext: Buffer; aeskeyHex: string; mediaType: number; rawsize: number }>;
  pendingInboundBatches: Array<{ msgs?: any[]; buf?: string; errcode?: number; ret?: number; errmsg?: string }>;
  getUpdatesCount: number;
  qrPollSequence: Array<Record<string, unknown>>;
  nextSendResponseMode: "ok" | "silent_drop" | "ret_minus_2";
  nextSendMsgIdCounter: bigint;
  cdnDownloadBlobs: Map<string, Buffer>;
}

const activeContexts: MockContext[] = [];

async function createMockEnv(opts?: { rateLimitMax?: number; windowMs?: number }): Promise<MockContext> {
  const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), "wxclaw-e2e-"));
  const receivedSendCalls: MockContext["receivedSendCalls"] = [];
  const uploadedBlobs: MockContext["uploadedBlobs"] = new Map();
  const pendingInboundBatches: MockContext["pendingInboundBatches"] = [];
  const cdnDownloadBlobs = new Map<string, Buffer>();
  const uploadMetaByParam = new Map<string, { aeskeyHex: string; mediaType: number; rawsize: number }>();

  const ctx: Partial<MockContext> = {
    stateDir,
    receivedSendCalls,
    uploadedBlobs,
    pendingInboundBatches,
    getUpdatesCount: 0,
    qrPollSequence: [],
    nextSendResponseMode: "ok",
    nextSendMsgIdCounter: 9223372036854775000n,
    cdnDownloadBlobs,
  };

  let qrPollIdx = 0;

  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const pathname = url.pathname;

      if (pathname === "/ilink/bot/get_bot_qrcode") {
        return Response.json({
          qrcode: "mock-qr-token-123",
          qrcode_img_content: "https://weixin.qq.com/x/mock-qr-123",
        });
      }

      if (pathname === "/ilink/bot/get_qrcode_status") {
        const next = ctx.qrPollSequence?.[qrPollIdx] ?? { status: "wait" };
        if (qrPollIdx < (ctx.qrPollSequence?.length ?? 0) - 1) {
          qrPollIdx += 1;
        }
        return Response.json(next);
      }

      if (pathname === "/ilink/bot/msg/notifystart" || pathname === "/ilink/bot/msg/notifystop") {
        return Response.json({ ret: 0, errmsg: "" });
      }

      if (pathname === "/ilink/bot/getupdates") {
        ctx.getUpdatesCount = (ctx.getUpdatesCount ?? 0) + 1;
        const batch = pendingInboundBatches.shift();
        if (!batch) {
          await new Promise((r) => setTimeout(r, 40));
          return Response.json({ ret: 0, msgs: [], get_updates_buf: "" });
        }
        // Return raw JSON with unquoted uint64 message_id to verify lossless parsing!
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
        receivedSendCalls.push({ headers: hdrs, body });

        if (ctx.nextSendResponseMode === "silent_drop") {
          // Simulate Tencent silent risk-control drop: ret=0, NO message_id!
          return new Response('{"ret":0,"errmsg":""}', {
            headers: { "Content-Type": "application/json" },
          });
        }
        if (ctx.nextSendResponseMode === "ret_minus_2") {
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
    rateLimitWindowMs: opts?.windowMs ?? 300_000,
    minSendIntervalMs: 0,
    pollTimeoutMs: 2_000,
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

    // 1. Daemon starts cleanly in awaiting_login without credentials.json
    const st0 = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(st0.status).toBe(200);
    expect(st0.data.state).toBe("awaiting_login");
    expect(st0.data.bound).toBe(false);

    // 2. QR Login flow (wait -> need_verifycode -> scaned -> confirmed)
    env.qrPollSequence = [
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
    expect(loginRes.daemon_reloaded).toBe(true);
    expect(fs.existsSync(env.daemon.config.loginQrPngPath)).toBe(true);
    const pngHeader = fs.readFileSync(env.daemon.config.loginQrPngPath).subarray(0, 4);
    expect(pngHeader.equals(Buffer.from([0x89, 0x50, 0x4e, 0x47]))).toBe(true);
    expect(fs.statSync(env.daemon.config.credentialsPath).mode & 0o777).toBe(0o600);

    // Verify daemon reloaded to running and does NOT leak bot_token
    const st1 = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(st1.data.state).toBe("running");
    expect(st1.data.bound).toBe(true);
    expect(st1.data.ilink_bot_id).toBe("bot001@im.bot");
    expect(JSON.stringify(st1.data)).not.toContain("super-secret-bot-token-xyz");

    // 3. Prepare inbound messages: TEXT (lossless uint64), IMAGE (hex aeskey), FILE (raw 16B base64 key), VOICE (32-char hex base64 key + STT text)
    const imgKey = crypto.randomBytes(16);
    const imgPlain = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.from("fake-png-data")]);
    env.cdnDownloadBlobs.set("img-dl-1", encryptAesEcb(imgPlain, imgKey));

    const fileKey = crypto.randomBytes(16);
    const filePlain = Buffer.from("%PDF-1.7\nQuarterly report plaintext body\n", "utf-8");
    env.cdnDownloadBlobs.set("file-dl-1", encryptAesEcb(filePlain, fileKey));

    const voiceKey = crypto.randomBytes(16);
    const voicePlain = Buffer.from("#!SILK_V3_mock_audio_bytes", "utf-8");
    env.cdnDownloadBlobs.set("voice-dl-1", encryptAesEcb(voicePlain, voiceKey));

    // Watch stream test concurrently
    const watchReceived: MessageRecord[] = [];
    const watchAbort = new AbortController();
    const watchTask = ipcWatchStream({
      socketPath: env.daemon.config.socketPath,
      signal: watchAbort.signal,
      onLine: (line) => watchReceived.push(JSON.parse(line) as MessageRecord),
    });
    await new Promise((r) => setTimeout(r, 50));

    env.pendingInboundBatches.push({
      buf: "cursor-batch-1",
      msgs: [
        // Raw JSON string with unquoted >53-bit uint64 message_id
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
                  aes_key: fileKey.toString("base64"), // raw 16-byte Base64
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
                  aes_key: encodeAesKeyForWire(voiceKey), // 32-char hex Base64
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

    // Verify lossless uint64 message_id & resolved quote
    const read1 = await ipcRequest<{ ok: boolean; message: MessageRecord }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/read/9223372036854775807",
    });
    expect(read1.status).toBe(200);
    expect(read1.data.message.server_msg_id).toBe("9223372036854775807");
    expect(read1.data.message.text).toBe("Hello from WeChat!");

    const read3 = await ipcRequest<{ ok: boolean; message: MessageRecord }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/read/9223372036854775809",
    });
    expect(read3.data.message.text).toBe("Voice transcript text preserved");
    expect(read3.data.message.quote_msg_id).toBe("9223372036854775807");
    expect(read3.data.message.quote_text).toBe("Hello from WeChat!");

    // Verify all 3 attachments were decrypted accurately and safely stored inside inboxDir
    const filesResp = await ipcRequest<{ ok: boolean; files: FileEntry[] }>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/files",
    });
    expect(filesResp.data.files).toHaveLength(3);

    const pdfEntry = filesResp.data.files.find((f) => f.kind === "file")!;
    expect(pdfEntry.status).toBe("downloaded");
    expect(pdfEntry.local_path.startsWith(env.daemon.config.inboxDir)).toBe(true);
    expect(path.basename(pdfEntry.local_path)).toBe("Q4 Report.pdf");
    expect(fs.readFileSync(pdfEntry.local_path).equals(filePlain)).toBe(true);
    expect(pdfEntry.sha256).toBe(sha256Hex(filePlain));

    const imgEntry = filesResp.data.files.find((f) => f.kind === "image")!;
    expect(fs.readFileSync(imgEntry.local_path).equals(imgPlain)).toBe(true);

    const voiceEntry = filesResp.data.files.find((f) => f.kind === "voice")!;
    expect(fs.readFileSync(voiceEntry.local_path).equals(voicePlain)).toBe(true);

    // Verify raw_json in SQLite NEVER contains context_token
    const rawRows = env.daemon.store.db.query<{ raw_json: string }, []>("SELECT raw_json FROM messages").all();
    expect(JSON.stringify(rawRows)).not.toContain("ctx-secret-live-001");

    // 4. Outbound send with --text AND 2 files (PDF + PNG), omitting --to (defaults to sole bound peer!)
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
    expect(sendRes.data.peer_id).toBe("owner@im.wechat");
    expect(sendRes.data.delivery_status).toBe("delivered");
    expect(sendRes.data.items_sent).toHaveLength(3);
    expect(sendRes.data.items_sent!.map((i) => i.type)).toEqual(["text", "file", "image"]);

    // Verify strict 1-item-per-sendmessage rule on the wire!
    expect(env.receivedSendCalls).toHaveLength(3);
    for (const call of env.receivedSendCalls) {
      expect(call.body.msg.item_list).toHaveLength(1);
      expect(call.body.msg.context_token).toBe("ctx-secret-live-001");
      expect(call.body.base_info.channel_version).toStartWith("3.0.1/wxclaw-");
      expect(call.headers["ilink-app-id"]).toBe("bot");
    }

    // Verify PDF upload was AES-128-ECB encrypted properly on mock CDN and matches plaintext byte-for-byte
    const pdfItem = env.receivedSendCalls[1].body.msg.item_list[0];
    expect(pdfItem.type).toBe(MessageItemType.FILE);
    expect(pdfItem.file_item.file_name).toBe("summary.pdf");
    expect(pdfItem.file_item.len).toBe(String(outPdfBytes.length));
    const pdfBlob = env.uploadedBlobs.get(pdfItem.file_item.media.encrypt_query_param)!;
    expect(pdfBlob.mediaType).toBe(UploadMediaType.FILE);
    const decryptedPdf = decryptAesEcb(pdfBlob.ciphertext, parseAesKey(pdfItem.file_item.media.aes_key));
    expect(decryptedPdf.equals(outPdfBytes)).toBe(true);

    // Verify PNG upload used UploadMediaType.IMAGE + MessageItemType.IMAGE
    const imgItem = env.receivedSendCalls[2].body.msg.item_list[0];
    expect(imgItem.type).toBe(MessageItemType.IMAGE);
    const imgBlob = env.uploadedBlobs.get(imgItem.image_item.media.encrypt_query_param)!;
    expect(imgBlob.mediaType).toBe(UploadMediaType.IMAGE);
    const decryptedImg = decryptAesEcb(imgBlob.ciphertext, parseAesKey(imgItem.image_item.media.aes_key));
    expect(decryptedImg.equals(outPngBytes)).toBe(true);
  });

  test("global rate limiter enforces 5 msgs / 5min cap and serializes concurrent agents", async () => {
    const env = await createMockEnv({ rateLimitMax: 5, windowMs: 300_000 });
    fs.writeFileSync(
      env.daemon.config.credentialsPath,
      JSON.stringify({
        bot_token: "tok-rl",
        ilink_bot_id: "bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
        saved_at_ms: Date.now(),
      }),
      { mode: 0o600 },
    );
    await env.daemon.reloadCredentials();
    env.daemon.store.upsertPeerInbound("u1@im.wechat", "ctx-rl", Date.now());

    // Fire 6 concurrent sends from different agents
    const responses = await Promise.all(
      [1, 2, 3, 4, 5, 6].map((n) =>
        ipcRequest<SendResponsePayload>({
          socketPath: env.daemon.config.socketPath,
          method: "POST",
          path: "/v1/send",
          body: { text: `msg-${n}`, agent: `agent-${n}` },
        }),
      ),
    );

    const okCount = responses.filter((r) => r.status === 200 && r.data.ok).length;
    const rlCount = responses.filter((r) => r.status === 429 && r.data.error_code === "rate_limited").length;
    expect(okCount).toBe(5);
    expect(rlCount).toBe(1);
    expect(env.receivedSendCalls).toHaveLength(5);
  });

  test("silent risk-control (ret=0 without message_id) trips circuit breaker with ZERO retries and blocks further sends until reset", async () => {
    const env = await createMockEnv({ rateLimitMax: 5 });
    fs.writeFileSync(
      env.daemon.config.credentialsPath,
      JSON.stringify({
        bot_token: "tok-cb",
        ilink_bot_id: "bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
        saved_at_ms: Date.now(),
      }),
      { mode: 0o600 },
    );
    await env.daemon.reloadCredentials();
    env.daemon.store.upsertPeerInbound("u1@im.wechat", "ctx-cb", Date.now());

    env.nextSendResponseMode = "silent_drop";

    const res1 = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { text: "probe", agent: "agent-x" },
    });

    expect(res1.status).toBe(503);
    expect(res1.data.ok).toBe(false);
    expect(res1.data.error_code).toBe("risk_control_tripped");
    expect(res1.data.delivery_status).toBe("silent_drop_suspected");
    // Must NEVER auto-retry! Exactly 1 upstream call.
    expect(env.receivedSendCalls).toHaveLength(1);

    // Status reflects risk_control_tripped
    const statusTripped = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.daemon.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(statusTripped.data.state).toBe("risk_control_tripped");
    expect(statusTripped.data.circuit_breaker.tripped).toBe(true);

    // Subsequent send is blocked locally without hitting upstream
    env.nextSendResponseMode = "ok";
    const res2 = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { text: "should-be-blocked", agent: "agent-y" },
    });
    expect(res2.status).toBe(503);
    expect(res2.data.error_code).toBe("risk_control_tripped");
    expect(env.receivedSendCalls).toHaveLength(1);

    // Manual circuit-reset restores sending
    const resetRes = await ipcRequest<{ ok: boolean; state: string }>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/circuit-reset",
    });
    expect(resetRes.status).toBe(200);
    expect(resetRes.data.ok).toBe(true);
    expect(resetRes.data.state).toBe("running");

    const res3 = await ipcRequest<SendResponsePayload>({
      socketPath: env.daemon.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { text: "after-reset", agent: "agent-y" },
    });
    expect(res3.status).toBe(200);
    expect(res3.data.ok).toBe(true);
    expect(env.receivedSendCalls).toHaveLength(2);
  });

  test("errcode -14 transitions daemon to session_expired cleanly without hammering getupdates", async () => {
    const env = await createMockEnv();
    env.pendingInboundBatches.push({ ret: 0, errcode: -14, errmsg: "session timeout" });

    fs.writeFileSync(
      env.daemon.config.credentialsPath,
      JSON.stringify({
        bot_token: "tok-expired",
        ilink_bot_id: "bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
        saved_at_ms: Date.now(),
      }),
      { mode: 0o600 },
    );
    await env.daemon.reloadCredentials();

    await waitUntil(async () => {
      const st = await ipcRequest<DaemonStatusPayload>({
        socketPath: env.daemon.config.socketPath,
        method: "GET",
        path: "/v1/status",
      });
      return st.data.state === "session_expired";
    });

    const pollsAtExpiry = env.getUpdatesCount;
    await new Promise((r) => setTimeout(r, 200));
    expect(env.getUpdatesCount).toBe(pollsAtExpiry);
  });

  test("rejects outbound send when 24h context window is expired without calling upstream", async () => {
    const env = await createMockEnv();
    fs.writeFileSync(
      env.daemon.config.credentialsPath,
      JSON.stringify({
        bot_token: "tok-win",
        ilink_bot_id: "bot@im.bot",
        baseurl: env.baseUrl,
        ilink_user_id: "u1@im.wechat",
        saved_at_ms: Date.now(),
      }),
      { mode: 0o600 },
    );
    await env.daemon.reloadCredentials();
    // Last inbound was 25 hours ago
    env.daemon.store.upsertPeerInbound("u1@im.wechat", "ctx-old", Date.now() - 25 * 3600 * 1000);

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
    env.qrPollSequence = [
      { status: "expired" },
      { status: "binded_redirect" },
    ];
    const res = await runQrLogin({
      config: env.daemon.config,
      timeoutSec: 10,
      json: true,
    });
    expect(res.ok).toBe(true);
    expect(res.status).toBe("binded_redirect");
  });
});
