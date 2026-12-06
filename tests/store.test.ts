import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  loadAccountsSync,
  removeAccountAtomic,
  setDefaultAccountAtomic,
  upsertAccountAtomic,
} from "../src/store/credentials.ts";
import { WxclawStore } from "../src/store/db.ts";

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wxclaw-store-test-"));
  tempDirs.push(dir);
  return dir;
}

function makeTempStore(): WxclawStore {
  const dir = makeTempDir();
  return new WxclawStore(path.join(dir, "wxclaw.sqlite"));
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("WxclawStore multi-agent cursor isolation & multi-account schema", () => {
  test("independent agent cursors do not steal unread messages from each other (unified & per-account)", () => {
    const store = makeTempStore();
    try {
      const m1 = store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-main@im.bot",
        server_msg_id: "9100000000000000001",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "first-main",
        created_at_ms: 1000,
      });
      const m2 = store.insertMessage({
        account_alias: "work",
        ilink_bot_id: "bot-work@im.bot",
        server_msg_id: "9100000000000000002",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "second-work",
        created_at_ms: 2000,
      });
      const m3 = store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-main@im.bot",
        server_msg_id: "9100000000000000003",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "third-main",
        created_at_ms: 3000,
      });

      // Unified inbox shows all 3 across both accounts with account tag
      const unifiedA = store.queryInbox({ cursor: "agent-a", unread: true });
      expect(unifiedA.messages.map((m) => `${m.account}:${m.text}`)).toEqual([
        "main:first-main",
        "work:second-work",
        "main:third-main",
      ]);

      // Account-filtered inbox shows only work messages
      const workOnly = store.queryInbox({ account: "work", cursor: "agent-a", unread: true });
      expect(workOnly.messages.map((m) => m.text)).toEqual(["second-work"]);

      // agent-a acks unified cursor up to m2 (using lossless server_msg_id)
      const ackA = store.ackCursor("agent-a", "9100000000000000002");
      expect(ackA.last_acked_seq).toBe(m2.seq);

      // agent-a unified only sees m3 now, while agent-b still sees all 3!
      expect(store.queryInbox({ cursor: "agent-a", unread: true }).messages.map((m) => m.text)).toEqual(["third-main"]);
      expect(store.queryInbox({ cursor: "agent-b", unread: true }).messages).toHaveLength(3);

      // Acking an older seq never rewinds
      const rewind = store.ackCursor("agent-a", String(m1.seq));
      expect(rewind.last_acked_seq).toBe(m2.seq);

      // Per-account cursor for agent-a on 'work' is independent of unified cursor
      expect(store.queryInbox({ account: "work", cursor: "agent-a", unread: true }).messages).toHaveLength(1);
      store.ackCursor("agent-a", String(m2.seq), "work");
      expect(store.queryInbox({ account: "work", cursor: "agent-a", unread: true }).messages).toHaveLength(0);

      // Same server_msg_id on two different accounts never collides!
      const dupOtherAcct = store.insertMessage({
        account_alias: "work",
        ilink_bot_id: "bot-work@im.bot",
        server_msg_id: "9100000000000000001",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "same-id-other-account",
        created_at_ms: 4000,
      });
      expect(dupOtherAcct.inserted).toBe(true);
      expect(m3.seq).toBeGreaterThan(m2.seq);
    } finally {
      store.close();
    }
  });

  test("tracks 24h active window per (account, peer) and never leaks context_token", () => {
    const store = makeTempStore();
    try {
      const now = 1_700_000_000_000;
      const windowMs = 24 * 60 * 60 * 1000;
      store.upsertPeerInbound("main", "alice@im.wechat", "secret-ctx-main", now - 3600 * 1000);
      store.upsertPeerInbound("work", "alice@im.wechat", "secret-ctx-work", now - 25 * 3600 * 1000);

      const peers = store.listPublicPeers(windowMs, { nowMs: now });
      expect(JSON.stringify(peers)).not.toContain("secret-ctx");

      const mainAlice = peers.find((p) => p.account === "main" && p.peer_id === "alice@im.wechat")!;
      expect(mainAlice.window_active).toBe(true);
      expect(mainAlice.window_remaining_sec).toBe(23 * 3600);

      const workAlice = peers.find((p) => p.account === "work" && p.peer_id === "alice@im.wechat")!;
      expect(workAlice.window_active).toBe(false);
      expect(workAlice.window_remaining_sec).toBe(0);
    } finally {
      store.close();
    }
  });

  test("auto-migrates legacy v1 SQLite schema and legacy single credentials.json cleanly", async () => {
    const dir = makeTempDir();
    const dbPath = path.join(dir, "wxclaw.sqlite");

    // Seed a legacy v1 SQLite database
    const legacyDb = new Database(dbPath);
    legacyDb.exec(`
      CREATE TABLE peers (peer_id TEXT PRIMARY KEY, latest_context_token TEXT, last_inbound_at_ms INTEGER, last_outbound_at_ms INTEGER, is_owner INTEGER DEFAULT 0);
      CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, server_msg_id TEXT UNIQUE, client_id TEXT, direction TEXT NOT NULL, peer_id TEXT NOT NULL, msg_type TEXT NOT NULL, text TEXT NOT NULL DEFAULT '', quote_msg_id TEXT, quote_text TEXT, created_at_ms INTEGER NOT NULL, raw_json TEXT);
      CREATE TABLE attachments (id INTEGER PRIMARY KEY AUTOINCREMENT, msg_seq INTEGER NOT NULL, kind TEXT NOT NULL, original_name TEXT NOT NULL, mime_type TEXT NOT NULL, size_bytes INTEGER NOT NULL, local_path TEXT NOT NULL, sha256 TEXT NOT NULL, status TEXT NOT NULL, error TEXT);
      CREATE TABLE agent_cursors (agent_name TEXT PRIMARY KEY, last_acked_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
      CREATE TABLE delivery_log (id INTEGER PRIMARY KEY AUTOINCREMENT, agent_name TEXT NOT NULL, peer_id TEXT NOT NULL, item_type TEXT NOT NULL, client_id TEXT NOT NULL, server_msg_id TEXT, file_path TEXT, ret INTEGER, errmsg TEXT, delivery_status TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
      CREATE TABLE kv_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      INSERT INTO peers VALUES ('u1@im.wechat', 'ctx-v1', 1000, NULL, 1);
      INSERT INTO messages (server_msg_id, direction, peer_id, msg_type, text, created_at_ms) VALUES ('9001', 'inbound', 'u1@im.wechat', 'text', 'legacy hello', 1000);
      INSERT INTO kv_state VALUES ('get_updates_buf', 'legacy-buf-1');
    `);
    legacyDb.close();

    // Opening with v2 WxclawStore migrates cleanly
    const migrated = new WxclawStore(dbPath);
    try {
      expect(migrated.getUpdatesBuf("main")).toBe("legacy-buf-1");
      const msg = migrated.getMessageByIdOrSeq("9001");
      expect(msg?.account).toBe("main");
      expect(msg?.text).toBe("legacy hello");
      expect(migrated.getPeer("main", "u1@im.wechat")?.latest_context_token).toBe("ctx-v1");
    } finally {
      migrated.close();
    }

    // Legacy credentials.json auto-migrates to accounts.json with 0600 perms
    const legacyCredsPath = path.join(dir, "credentials.json");
    const accountsPath = path.join(dir, "accounts.json");
    fs.writeFileSync(
      legacyCredsPath,
      JSON.stringify({
        bot_token: "legacy-tok",
        ilink_bot_id: "legacy@im.bot",
        baseurl: "https://ilinkai.weixin.qq.com",
        ilink_user_id: "u1@im.wechat",
        saved_at_ms: 1234,
      }),
      { mode: 0o600 },
    );
    const loaded = loadAccountsSync(accountsPath, legacyCredsPath);
    expect(loaded).toHaveLength(1);
    expect(loaded[0].alias).toBe("main");
    expect(loaded[0].is_default).toBe(true);
    expect(fs.statSync(accountsPath).mode & 0o777).toBe(0o600);

    // Upsert second account, switch default, remove first account
    await upsertAccountAtomic({
      accountsPath,
      alias: "work",
      creds: {
        bot_token: "work-tok",
        ilink_bot_id: "work@im.bot",
        baseurl: "https://ilinkai.weixin.qq.com",
        ilink_user_id: "u2@im.wechat",
      },
    });
    const afterAdd = loadAccountsSync(accountsPath);
    expect(afterAdd).toHaveLength(2);
    expect(afterAdd.find((a) => a.alias === "main")?.is_default).toBe(true);
    expect(afterAdd.find((a) => a.alias === "work")?.is_default).toBe(false);

    await setDefaultAccountAtomic({ accountsPath, alias: "work" });
    expect(loadAccountsSync(accountsPath).find((a) => a.alias === "work")?.is_default).toBe(true);

    await removeAccountAtomic({ accountsPath, alias: "work" });
    const afterRemove = loadAccountsSync(accountsPath);
    expect(afterRemove).toHaveLength(1);
    expect(afterRemove[0].alias).toBe("main");
    expect(afterRemove[0].is_default).toBe(true);
  });
});
