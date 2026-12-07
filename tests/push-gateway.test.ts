import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ipcRequest } from "../src/cli/ipc-client.ts";
import { isSafePrivateHost, loadConfig, WXCLAW_VERSION } from "../src/config.ts";
import { WxclawDaemon, type DaemonStatusPayload, type SendResponsePayload } from "../src/daemon/daemon.ts";
import { PushHttpServer } from "../src/daemon/push-http.ts";
import { OutboundGuard, RateLimitError } from "../src/daemon/rate-limiter.ts";
import { decryptAesEcb, parseAesKey } from "../src/protocol/crypto.ts";
import { redactSecrets } from "../src/protocol/json.ts";
import { MessageItemType, UploadMediaType } from "../src/protocol/types.ts";
import { upsertAccountAtomic } from "../src/store/credentials.ts";
import { hashPushToken, WxclawStore, type PushTokenPublic } from "../src/store/db.ts";

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

function makeTempDir(prefix = "wxclaw-push-test-"): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn();
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("OutboundGuard priority queue & urgent reserve slot", () => {
  test("caps normal sends at (max - urgentReserve) while allowing urgent sends into reserved slot", async () => {
    const dir = makeTempDir();
    const store = new WxclawStore(path.join(dir, "wxclaw.sqlite"));
    cleanups.push(() => store.close());

    const guard = new OutboundGuard({
      accountAlias: "main",
      store,
      maxPerWindow: 5,
      urgentReserve: 1,
      windowMs: 300_000,
      minIntervalMs: 0,
    });

    const snap0 = guard.getRateLimitSnapshot();
    expect(snap0.limit).toBe(5);
    expect(snap0.urgent_reserve).toBe(1);
    expect(snap0.normal_limit).toBe(4);
    expect(snap0.normal_remaining).toBe(4);
    expect(snap0.urgent_remaining).toBe(5);

    const now = Date.now();
    for (let i = 0; i < 4; i++) {
      store.insertDeliveryLog({
        account_alias: "main",
        agent_name: "normal-agent",
        peer_id: "u1@im.wechat",
        item_type: "text",
        client_id: `c-${i}`,
        server_msg_id: `m-${i}`,
        delivery_status: "delivered",
        created_at_ms: now - (4 - i) * 1000,
      });
    }

    const snap4 = guard.getRateLimitSnapshot(now);
    expect(snap4.used).toBe(4);
    expect(snap4.normal_remaining).toBe(0);
    expect(snap4.urgent_remaining).toBe(1);

    // Normal send is rejected because 4/4 normal slots are used (5th is reserved for urgent)
    await expect(guard.acquireCapacity(1, { priority: "normal", wait: false })).rejects.toThrow(
      RateLimitError,
    );

    // Urgent send succeeds immediately using the reserved 5th slot!
    await expect(guard.acquireCapacity(1, { priority: "urgent", wait: false })).resolves.toBeUndefined();

    // Once 5th delivery lands, BOTH normal and urgent are rate-limited
    store.insertDeliveryLog({
      account_alias: "main",
      agent_name: "urgent-qr",
      peer_id: "u1@im.wechat",
      item_type: "image",
      client_id: "c-4",
      server_msg_id: "m-4",
      delivery_status: "delivered",
      created_at_ms: now,
    });

    const snap5 = guard.getRateLimitSnapshot(now);
    expect(snap5.used).toBe(5);
    expect(snap5.normal_remaining).toBe(0);
    expect(snap5.urgent_remaining).toBe(0);
    expect(snap5.next_slot_in_sec).toBeGreaterThan(0);

    await expect(guard.acquireCapacity(1, { priority: "urgent", wait: false })).rejects.toThrow(
      RateLimitError,
    );
    await expect(guard.acquireCapacity(1, { priority: "normal", wait: false })).rejects.toThrow(
      RateLimitError,
    );
  });

  test("urgent tasks jump ahead of queued normal tasks while preserving FIFO per priority", async () => {
    const dir = makeTempDir();
    const store = new WxclawStore(path.join(dir, "wxclaw.sqlite"));
    cleanups.push(() => store.close());

    const guard = new OutboundGuard({
      accountAlias: "main",
      store,
      maxPerWindow: 5,
      urgentReserve: 1,
      windowMs: 300_000,
      minIntervalMs: 0,
    });

    const order: string[] = [];
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });

    const pN1 = guard.enqueue(
      async () => {
        order.push("N1");
        await firstGate;
      },
      { priority: "normal" },
    );

    const pN2 = guard.enqueue(
      async () => {
        order.push("N2");
      },
      { priority: "normal" },
    );
    const pN3 = guard.enqueue(
      async () => {
        order.push("N3");
      },
      { priority: "normal" },
    );
    const pU1 = guard.enqueue(
      async () => {
        order.push("U1");
      },
      { priority: "urgent" },
    );
    const pU2 = guard.enqueue(
      async () => {
        order.push("U2");
      },
      { priority: "urgent" },
    );

    releaseFirst();
    await Promise.all([pN1, pN2, pN3, pU1, pU2]);

    expect(order).toEqual(["N1", "U1", "U2", "N2", "N3"]);
  });
});

describe("WxclawStore push_tokens lifecycle & SHA-256 security", () => {
  test("stores only SHA-256 hash (no plaintext), enforces TTL, max_uses, and revocation", () => {
    const dir = makeTempDir();
    const dbPath = path.join(dir, "wxclaw.sqlite");
    const store = new WxclawStore(dbPath);
    cleanups.push(() => store.close());

    const t0 = 1_700_000_000_000;
    const created = store.createPushToken({
      account_alias: "main",
      peer_id: "owner@im.wechat",
      scopes: ["send_text", "send_file"],
      priority: "urgent",
      max_uses: 2,
      ttl_ms: 60_000,
      label: "login-qr",
      nowMs: t0,
    });

    expect(created.record.token_id).toMatch(/^ptk_[0-9a-f]{8}$/);
    expect(created.token).toMatch(/^wxp_[A-Za-z0-9_-]{32,}$/);
    expect(redactSecrets(`Authorization: Bearer ${created.token}`)).not.toContain(created.token);
    expect(redactSecrets(`raw=${created.token}`)).not.toContain(created.token);

    // Verify raw token is NEVER persisted in SQLite; only SHA-256 hex digest is stored
    const rawRow = store.db
      .query<{ token_hash: string }, [string]>("SELECT token_hash FROM push_tokens WHERE token_id = ?")
      .get(created.record.token_id)!;
    expect(rawRow.token_hash).toBe(hashPushToken(created.token));
    expect(rawRow.token_hash).not.toBe(created.token);
    const dumpAll = JSON.stringify(store.db.query("SELECT * FROM push_tokens").all());
    expect(dumpAll).not.toContain(created.token);

    // List metadata never contains token or hash
    const listed = store.listPushTokens({ nowMs: t0 + 1000 });
    expect(listed).toHaveLength(1);
    expect(JSON.stringify(listed)).not.toContain(created.token);
    expect(JSON.stringify(listed)).not.toContain(rawRow.token_hash);

    // Valid auth
    const okAuth = store.authenticatePushToken(created.token, t0 + 1000);
    expect(okAuth.ok).toBe(true);

    // Bad auth
    const badAuth = store.authenticatePushToken(`${created.token}x`, t0 + 1000);
    expect(badAuth.ok).toBe(false);
    if (!badAuth.ok) expect(badAuth.code).toBe("invalid_token");

    // Expired auth
    const expAuth = store.authenticatePushToken(created.token, t0 + 60_001);
    expect(expAuth.ok).toBe(false);
    if (!expAuth.ok) expect(expAuth.code).toBe("token_expired");

    // Atomic use claims up to max_uses=2
    const c1 = store.claimPushTokenUse(created.record.token_id, t0 + 2000);
    expect(c1?.used_count).toBe(1);
    expect(c1?.uses_remaining).toBe(1);

    const c2 = store.claimPushTokenUse(created.record.token_id, t0 + 3000);
    expect(c2?.used_count).toBe(2);
    expect(c2?.uses_remaining).toBe(0);

    // 3rd claim fails atomically
    expect(store.claimPushTokenUse(created.record.token_id, t0 + 4000)).toBeNull();
    const exAuth = store.authenticatePushToken(created.token, t0 + 4000);
    expect(exAuth.ok).toBe(false);
    if (!exAuth.ok) expect(exAuth.code).toBe("token_exhausted");

    // Refund restores 1 use
    store.refundPushTokenUse(created.record.token_id);
    expect(store.authenticatePushToken(created.token, t0 + 4000).ok).toBe(true);

    // Revoke immediately blocks auth & hides from default active list
    const rev = store.revokePushToken(created.record.token_id, t0 + 5000);
    expect(rev?.status).toBe("revoked");
    const revAuth = store.authenticatePushToken(created.token, t0 + 5001);
    expect(revAuth.ok).toBe(false);
    if (!revAuth.ok) expect(revAuth.code).toBe("token_revoked");

    expect(store.listPushTokens({ nowMs: t0 + 5001 })).toHaveLength(0);
    expect(store.listPushTokens({ includeInactive: true, nowMs: t0 + 5001 })).toHaveLength(1);
  });

  test("migrates existing v2 SQLite database cleanly to v3 without losing data", () => {
    const dir = makeTempDir();
    const dbPath = path.join(dir, "v2.sqlite");

    const v2 = new Database(dbPath);
    v2.exec(`
      CREATE TABLE peers (account_alias TEXT NOT NULL, peer_id TEXT NOT NULL, latest_context_token TEXT, last_inbound_at_ms INTEGER, last_outbound_at_ms INTEGER, is_owner INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (account_alias, peer_id));
      CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, account_alias TEXT NOT NULL DEFAULT 'main', ilink_bot_id TEXT NOT NULL DEFAULT '', server_msg_id TEXT, client_id TEXT, direction TEXT NOT NULL, peer_id TEXT NOT NULL, msg_type TEXT NOT NULL, text TEXT NOT NULL DEFAULT '', quote_msg_id TEXT, quote_text TEXT, created_at_ms INTEGER NOT NULL, raw_json TEXT, UNIQUE(account_alias, server_msg_id));
      CREATE TABLE attachments (id INTEGER PRIMARY KEY AUTOINCREMENT, msg_seq INTEGER NOT NULL, kind TEXT NOT NULL, original_name TEXT NOT NULL, mime_type TEXT NOT NULL, size_bytes INTEGER NOT NULL, local_path TEXT NOT NULL, sha256 TEXT NOT NULL, status TEXT NOT NULL, error TEXT);
      CREATE TABLE agent_cursors (agent_name TEXT NOT NULL, account_scope TEXT NOT NULL DEFAULT '', last_acked_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL, PRIMARY KEY (agent_name, account_scope));
      CREATE TABLE delivery_log (id INTEGER PRIMARY KEY AUTOINCREMENT, account_alias TEXT NOT NULL DEFAULT 'main', ilink_bot_id TEXT NOT NULL DEFAULT '', agent_name TEXT NOT NULL, peer_id TEXT NOT NULL, item_type TEXT NOT NULL, client_id TEXT NOT NULL, server_msg_id TEXT, file_path TEXT, ret INTEGER, errmsg TEXT, delivery_status TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
      CREATE TABLE kv_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      INSERT INTO messages (account_alias, server_msg_id, direction, peer_id, msg_type, text, created_at_ms) VALUES ('main', '777', 'inbound', 'u1@im.wechat', 'text', 'v2 preserved', 1000);
      PRAGMA user_version = 2;
    `);
    v2.close();

    const migrated = new WxclawStore(dbPath);
    cleanups.push(() => migrated.close());

    expect(migrated.getMessageByIdOrSeq("777")?.text).toBe("v2 preserved");
    const tok = migrated.createPushToken({
      account_alias: "main",
      peer_id: "u1@im.wechat",
      ttl_ms: 60_000,
    });
    expect(migrated.authenticatePushToken(tok.token).ok).toBe(true);
  });
});

describe("Private-interface bind safety", () => {
  test("isSafePrivateHost permits loopback, RFC1918, and Tailscale CGNAT while rejecting wildcard & public IPs", () => {
    expect(isSafePrivateHost("127.0.0.1")).toBe(true);
    expect(isSafePrivateHost("localhost")).toBe(true);
    expect(isSafePrivateHost("::1")).toBe(true);
    expect(isSafePrivateHost("100.67.121.77")).toBe(true);
    expect(isSafePrivateHost("100.64.0.1")).toBe(true);
    expect(isSafePrivateHost("100.127.255.254")).toBe(true);
    expect(isSafePrivateHost("10.0.0.5")).toBe(true);
    expect(isSafePrivateHost("172.16.0.1")).toBe(true);
    expect(isSafePrivateHost("192.168.1.50")).toBe(true);

    expect(isSafePrivateHost("0.0.0.0")).toBe(false);
    expect(isSafePrivateHost("::")).toBe(false);
    expect(isSafePrivateHost("*")).toBe(false);
    expect(isSafePrivateHost("173.231.15.26")).toBe(false);
    expect(isSafePrivateHost("8.8.8.8")).toBe(false);
    expect(isSafePrivateHost("100.63.255.255")).toBe(false);
    expect(isSafePrivateHost("100.128.0.1")).toBe(false);
  });

  test("PushHttpServer refuses to bind 0.0.0.0 or public IPs unless explicitly opted in", () => {
    const dir = makeTempDir();
    const store = new WxclawStore(path.join(dir, "wxclaw.sqlite"));
    cleanups.push(() => store.close());

    for (const unsafeHost of ["0.0.0.0", "::", "173.231.15.26"]) {
      const cfg = loadConfig({
        stateDir: dir,
        pushHttpEnable: true,
        pushHttpHosts: [unsafeHost],
        pushHttpPort: 0,
        pushHttpAllowPublicBind: false,
      });
      const srv = new PushHttpServer({
        config: cfg,
        store,
        handleSend: async () => ({ status: 200, body: { ok: true } }),
        log: () => {},
      });
      expect(() => srv.start()).toThrow(/Refusing to bind push HTTP server to non-private host/);
    }
  });
});

describe("End-to-end Fast-Push HTTP Gateway (/v1/health, /v1/push) & Urgent Reserve", () => {
  async function setupPushEnv(opts?: {
    rateLimitMax?: number;
    rateLimitUrgentReserve?: number;
    windowMs?: number;
  }) {
    const stateDir = makeTempDir("wxclaw-push-e2e-");
    const receivedSendCalls: Array<{ body: any }> = [];
    const uploadedBlobs = new Map<string, { ciphertext: Buffer; mediaType: number }>();
    const uploadMeta = new Map<string, { mediaType: number }>();
    let sendMode: "ok" | "silent_drop" = "ok";
    let msgId = 9300000000000000000n;

    let mockApiPort = 0;
    const mockApi = Bun.serve({
      port: 0,
      async fetch(req): Promise<Response> {
        const url = new URL(req.url);
        if (url.pathname === "/ilink/bot/msg/notifystart" || url.pathname === "/ilink/bot/msg/notifystop") {
          return Response.json({ ret: 0, errmsg: "" });
        }
        if (url.pathname === "/ilink/bot/getupdates") {
          await new Promise((r) => setTimeout(r, 60));
          return Response.json({ ret: 0, msgs: [], get_updates_buf: "" });
        }
        if (url.pathname === "/ilink/bot/getuploadurl") {
          const body = (await req.json()) as { filekey: string; media_type: number };
          const upParam = `up-${body.filekey}`;
          uploadMeta.set(upParam, { mediaType: body.media_type });
          return Response.json({
            upload_param: upParam,
            upload_full_url: `http://127.0.0.1:${mockApiPort}/c2c/upload?encrypted_query_param=${encodeURIComponent(upParam)}`,
          });
        }
        if (url.pathname === "/c2c/upload") {
          const upParam = url.searchParams.get("encrypted_query_param") ?? "";
          const meta = uploadMeta.get(upParam);
          const ciphertext = Buffer.from(await req.arrayBuffer());
          const dlParam = `dl-${upParam}`;
          uploadedBlobs.set(dlParam, { ciphertext, mediaType: meta?.mediaType ?? 0 });
          return new Response("ok", { status: 200, headers: { "x-encrypted-param": dlParam } });
        }
        if (url.pathname === "/ilink/bot/sendmessage") {
          const body = await req.json();
          receivedSendCalls.push({ body });
          if (sendMode === "silent_drop") {
            return new Response('{"ret":0,"errmsg":""}', {
              headers: { "Content-Type": "application/json" },
            });
          }
          msgId += 1n;
          return new Response(`{"ret":0,"errmsg":"","message_id":${msgId.toString()}}`, {
            headers: { "Content-Type": "application/json" },
          });
        }
        return new Response("Not Found", { status: 404 });
      },
    });

    mockApiPort = mockApi.port ?? 0;
    const baseUrl = `http://127.0.0.1:${mockApiPort}`;
    const config = loadConfig({
      stateDir,
      apiBaseUrl: baseUrl,
      cdnBaseUrl: `${baseUrl}/c2c`,
      rateLimitMax: opts?.rateLimitMax ?? 5,
      rateLimitUrgentReserve: opts?.rateLimitUrgentReserve ?? 1,
      rateLimitWindowMs: opts?.windowMs ?? 300_000,
      minSendIntervalMs: 0,
      pollTimeoutMs: 2_000,
      pushHttpEnable: true,
      pushHttpHosts: ["127.0.0.1"],
      pushHttpPort: 0,
    });

    await upsertAccountAtomic({
      accountsPath: config.accountsPath,
      alias: "main",
      creds: {
        bot_token: "tok-push-test",
        ilink_bot_id: "bot-push@im.bot",
        baseurl: baseUrl,
        ilink_user_id: "owner@im.wechat",
      },
    });

    const daemon = new WxclawDaemon(config, { log: () => {} });
    await daemon.start();
    daemon.store.upsertPeerInbound("main", "owner@im.wechat", "ctx-live-push", Date.now());

    cleanups.push(async () => {
      await daemon.stop();
      mockApi.stop(true);
    });

    const pushEndpoint = daemon.pushHttp.getEndpoints()[0];
    return {
      daemon,
      config,
      pushEndpoint,
      receivedSendCalls,
      uploadedBlobs,
      setSendMode: (m: "ok" | "silent_drop") => {
        sendMode = m;
      },
    };
  }

  test("health check, auth rejection, JSON text push, multipart image upload + temp cleanup, scopes, max_uses, and revoke", async () => {
    const env = await setupPushEnv({ rateLimitMax: 10, rateLimitUrgentReserve: 1 });

    // 1. GET /v1/health leaks no accounts or peers
    const healthRes = await fetch(`${env.pushEndpoint}/v1/health`);
    expect(healthRes.status).toBe(200);
    const healthBody = (await healthRes.json()) as { ok: boolean; version: string };
    expect(healthBody).toEqual({ ok: true, version: WXCLAW_VERSION });
    expect(JSON.stringify(healthBody)).not.toContain("owner@im.wechat");

    // Verify status payload exposes push_http metadata
    const stRes = await ipcRequest<DaemonStatusPayload>({
      socketPath: env.config.socketPath,
      method: "GET",
      path: "/v1/status",
    });
    expect(stRes.data.push_http.enabled).toBe(true);
    expect(stRes.data.push_http.endpoints).toEqual([env.pushEndpoint]);

    // 2. Missing or bad auth -> 401
    const noAuth = await fetch(`${env.pushEndpoint}/v1/push`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ text: "nope" }),
    });
    expect(noAuth.status).toBe(401);

    const badAuth = await fetch(`${env.pushEndpoint}/v1/push`, {
      method: "POST",
      headers: {
        Authorization: "Bearer wxp_invalid_token_value",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "nope" }),
    });
    expect(badAuth.status).toBe(401);

    // 3. Create scoped urgent token via IPC (omitting `to` defaults to owner_user_id!)
    const created = await ipcRequest<{
      ok: boolean;
      token_id: string;
      token: string;
      account: string;
      peer_id: string;
      push_url: string;
      curl_example: string;
      uses_remaining: number;
    }>({
      socketPath: env.config.socketPath,
      method: "POST",
      path: "/v1/tokens",
      body: {
        account: "main",
        ttl_ms: 120_000,
        max_uses: 2,
        priority: "urgent",
        scopes: ["send_text", "send_file"],
        label: "qr-login",
      },
    });
    expect(created.status).toBe(200);
    expect(created.data.ok).toBe(true);
    expect(created.data.peer_id).toBe("owner@im.wechat");
    expect(created.data.push_url).toBe(`${env.pushEndpoint}/v1/push`);
    expect(created.data.curl_example).toContain(created.data.token);

    // GET /v1/tokens never returns raw token
    const listRes = await ipcRequest<{ ok: boolean; tokens: PushTokenPublic[] }>({
      socketPath: env.config.socketPath,
      method: "GET",
      path: "/v1/tokens",
    });
    expect(listRes.data.tokens).toHaveLength(1);
    expect(JSON.stringify(listRes.data)).not.toContain(created.data.token);

    // 4. Use #1: JSON text push
    const textPush = await fetch(created.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${created.data.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "Fast push text!" }),
    });
    expect(textPush.status).toBe(200);
    const textPushBody = (await textPush.json()) as {
      ok: boolean;
      token_id: string;
      items_sent: number;
      message_ids: string[];
      uses_remaining: number;
      latency_ms: number;
    };
    expect(textPushBody.ok).toBe(true);
    expect(textPushBody.token_id).toBe(created.data.token_id);
    expect(textPushBody.items_sent).toBe(1);
    expect(textPushBody.message_ids).toHaveLength(1);
    expect(textPushBody.uses_remaining).toBe(1);
    expect(typeof textPushBody.latency_ms).toBe("number");

    // 5. Use #2: multipart/form-data image + caption upload
    const qrPngBytes = Buffer.concat([
      Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
      Buffer.from("mock-qr-png-pixels-1234567890"),
    ]);
    const form = new FormData();
    form.append("text", "请30秒内扫码");
    form.append("file", new File([qrPngBytes], "login-qr.png", { type: "image/png" }));

    const filePush = await fetch(created.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${created.data.token}`,
      },
      body: form,
    });
    expect(filePush.status).toBe(200);
    const filePushBody = (await filePush.json()) as {
      ok: boolean;
      items_sent: number;
      message_ids: string[];
      uses_remaining: number;
    };
    expect(filePushBody.ok).toBe(true);
    expect(filePushBody.items_sent).toBe(2);
    expect(filePushBody.message_ids).toHaveLength(2);
    expect(filePushBody.uses_remaining).toBe(0);

    // Verify encrypted CDN upload matches uploaded PNG bytes and temp dir is completely clean!
    const lastCall = env.receivedSendCalls[env.receivedSendCalls.length - 1];
    const imgItem = lastCall.body.msg.item_list[0];
    expect(imgItem.type).toBe(MessageItemType.IMAGE);
    const uploaded = env.uploadedBlobs.get(imgItem.image_item.media.encrypt_query_param)!;
    expect(uploaded.mediaType).toBe(UploadMediaType.IMAGE);
    const decrypted = decryptAesEcb(uploaded.ciphertext, parseAesKey(imgItem.image_item.media.aes_key));
    expect(decrypted.equals(qrPngBytes)).toBe(true);
    expect(fs.readdirSync(env.config.pushTempDir)).toHaveLength(0);

    // 6. Use #3: max_uses=2 exhausted -> 403 token_exhausted
    const exhausted = await fetch(created.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${created.data.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "should fail" }),
    });
    expect(exhausted.status).toBe(403);
    expect(((await exhausted.json()) as { error_code: string }).error_code).toBe("token_exhausted");

    // 7. Scope enforcement: text-only token rejects file upload without consuming uses
    const textOnly = await ipcRequest<{ token_id: string; token: string; push_url: string }>({
      socketPath: env.config.socketPath,
      method: "POST",
      path: "/v1/tokens",
      body: { scopes: ["send_text"], max_uses: 1, ttl_ms: 60_000 },
    });
    const deniedForm = new FormData();
    deniedForm.append("file", new File([qrPngBytes], "qr.png", { type: "image/png" }));
    const scopeDenied = await fetch(textOnly.data.push_url, {
      method: "POST",
      headers: { Authorization: `Bearer ${textOnly.data.token}` },
      body: deniedForm,
    });
    expect(scopeDenied.status).toBe(403);
    expect(((await scopeDenied.json()) as { error_code: string }).error_code).toBe("scope_denied");
    expect(fs.readdirSync(env.config.pushTempDir)).toHaveLength(0);

    // Revoke token -> subsequent push returns 401 token_revoked
    const revokeRes = await ipcRequest<{ ok: boolean; token: PushTokenPublic }>({
      socketPath: env.config.socketPath,
      method: "POST",
      path: "/v1/tokens/revoke",
      body: { token_id: textOnly.data.token_id },
    });
    expect(revokeRes.status).toBe(200);
    expect(revokeRes.data.token.status).toBe("revoked");

    const afterRevoke = await fetch(textOnly.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${textOnly.data.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "after revoke" }),
    });
    expect(afterRevoke.status).toBe(401);
    expect(((await afterRevoke.json()) as { error_code: string }).error_code).toBe("token_revoked");
  });

  test("urgent push token claims the 5th reserved slot when normal sends are saturated at 4/5, and refunds on circuit-breaker open", async () => {
    const env = await setupPushEnv({ rateLimitMax: 5, rateLimitUrgentReserve: 1 });

    // Send 4 normal messages via IPC -> fills 4/4 normal slots
    for (let i = 1; i <= 4; i++) {
      const r = await ipcRequest<SendResponsePayload>({
        socketPath: env.config.socketPath,
        method: "POST",
        path: "/v1/send",
        body: { account: "main", text: `normal-${i}`, agent: "normal-worker" },
      });
      expect(r.status).toBe(200);
    }

    // 5th normal send fails with 429 rate_limited (5th slot is reserved for urgent!)
    const normal5 = await ipcRequest<SendResponsePayload>({
      socketPath: env.config.socketPath,
      method: "POST",
      path: "/v1/send",
      body: { account: "main", text: "normal-5-blocked", agent: "normal-worker" },
    });
    expect(normal5.status).toBe(429);
    expect(normal5.data.error_code).toBe("rate_limited");

    // Urgent push token STILL gets the 5th reserved slot immediately!
    const urgentTok = await ipcRequest<{ token_id: string; token: string; push_url: string }>({
      socketPath: env.config.socketPath,
      method: "POST",
      path: "/v1/tokens",
      body: { priority: "urgent", max_uses: 2, ttl_ms: 60_000, label: "urgent-qr" },
    });

    const urgentPush = await fetch(urgentTok.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${urgentTok.data.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "URGENT QR!", wait: false }),
    });
    expect(urgentPush.status).toBe(200);
    const urgentPushBody = (await urgentPush.json()) as { ok: boolean; uses_remaining: number };
    expect(urgentPushBody.ok).toBe(true);
    expect(urgentPushBody.uses_remaining).toBe(1);

    // Trip circuit breaker manually and verify push returns 503 AND refunds the token use!
    env.daemon.store.setCircuitBreaker("main", {
      tripped: true,
      reason: "test trip",
      tripped_at_ms: Date.now(),
    });
    const cbPush = await fetch(urgentTok.data.push_url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${urgentTok.data.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ text: "blocked by breaker", wait: false }),
    });
    expect(cbPush.status).toBe(503);
    expect(((await cbPush.json()) as { error_code: string }).error_code).toBe("risk_control_tripped");

    // Token still has 1 use remaining because circuit breaker rejected before sending
    const tokMeta = env.daemon.store.getPushTokenById(urgentTok.data.token_id);
    expect(tokMeta?.uses_remaining).toBe(1);
  });

  test("urgent send is never blocked behind a normal send waiting for rate-limit capacity", async () => {
    const env = await setupPushEnv({ rateLimitMax: 5, rateLimitUrgentReserve: 1, windowMs: 600 });

    // Saturate normal slots (4/4 normal used, 1 urgent slot reserved)
    for (let i = 1; i <= 4; i++) {
      const r = await ipcRequest<SendResponsePayload>({
        socketPath: env.config.socketPath,
        method: "POST",
        path: "/v1/send",
        body: { account: "main", text: `fill-${i}`, agent: "batch" },
      });
      expect(r.status).toBe(200);
    }

    const completions: string[] = [];

    // Start a normal send with wait=true (must wait ~600ms for a normal slot)
    const waitingNormal = env.daemon
      .handleSend({
        account: "main",
        text: "slow-normal-waiter",
        agent: "batch",
        wait: true,
        priority: "normal",
      })
      .then((res) => {
        completions.push("normal");
        return res;
      });

    // Give the normal send a moment to enter the guard and release lock while sleeping
    await new Promise((r) => setTimeout(r, 30));

    // Urgent send MUST succeed immediately without waiting for waitingNormal!
    const t0 = Date.now();
    const urgentRes = await env.daemon.handleSend({
      account: "main",
      text: "instant-urgent-qr",
      agent: "qr-script",
      priority: "urgent",
      wait: false,
    });
    completions.push("urgent");
    const elapsed = Date.now() - t0;

    expect(urgentRes.status).toBe(200);
    expect(urgentRes.body.ok).toBe(true);
    expect(elapsed).toBeLessThan(250);

    // Waiting normal send cleanly succeeds after window rolls over
    const normalRes = await waitingNormal;
    expect(normalRes.status).toBe(200);
    expect(normalRes.body.ok).toBe(true);
    expect(completions).toEqual(["urgent", "normal"]);
  });
});
