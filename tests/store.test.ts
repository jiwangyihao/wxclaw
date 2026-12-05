import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { WxclawStore } from "../src/store/db.ts";

const tempDirs: string[] = [];

function makeTempStore(): WxclawStore {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wxclaw-store-test-"));
  tempDirs.push(dir);
  return new WxclawStore(path.join(dir, "wxclaw.sqlite"));
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("WxclawStore multi-agent cursor isolation & peer window tracking", () => {
  test("independent agent cursors do not steal unread messages from each other", () => {
    const store = makeTempStore();
    try {
      const m1 = store.insertMessage({
        server_msg_id: "9100000000000000001",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "first",
        created_at_ms: 1000,
      });
      const m2 = store.insertMessage({
        server_msg_id: "9100000000000000002",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "second",
        created_at_ms: 2000,
      });
      const m3 = store.insertMessage({
        server_msg_id: "9100000000000000003",
        direction: "inbound",
        peer_id: "alice@im.wechat",
        msg_type: "text",
        text: "third",
        created_at_ms: 3000,
      });

      // Both agents initially see all 3 messages
      expect(store.queryInbox({ cursor: "agent-a", unread: true }).messages.map((m) => m.text)).toEqual([
        "first",
        "second",
        "third",
      ]);
      expect(store.queryInbox({ cursor: "agent-b", unread: true }).messages.map((m) => m.text)).toEqual([
        "first",
        "second",
        "third",
      ]);

      // agent-a acks up to m2 (using lossless server_msg_id!)
      const ackA = store.ackCursor("agent-a", "9100000000000000002");
      expect(ackA.last_acked_seq).toBe(m2.seq);

      // agent-a only sees m3 now
      expect(store.queryInbox({ cursor: "agent-a", unread: true }).messages.map((m) => m.text)).toEqual(["third"]);

      // agent-b STILL sees all 3 messages!
      expect(store.queryInbox({ cursor: "agent-b", unread: true }).messages.map((m) => m.text)).toEqual([
        "first",
        "second",
        "third",
      ]);

      // Acking an older seq for agent-a never rewinds the cursor
      const rewind = store.ackCursor("agent-a", String(m1.seq));
      expect(rewind.last_acked_seq).toBe(m2.seq);

      // agent-b acks all 3 by seq
      store.ackCursor("agent-b", String(m3.seq));
      expect(store.queryInbox({ cursor: "agent-b", unread: true }).messages).toHaveLength(0);
      expect(store.queryInbox({ cursor: "agent-a", unread: true }).messages).toHaveLength(1);
    } finally {
      store.close();
    }
  });

  test("tracks 24h active window and never leaks context_token in public peer status", () => {
    const store = makeTempStore();
    try {
      const now = 1_700_000_000_000;
      const windowMs = 24 * 60 * 60 * 1000;
      store.upsertPeerInbound("active@im.wechat", "secret-ctx-token-1", now - 3600 * 1000);
      store.upsertPeerInbound("expired@im.wechat", "secret-ctx-token-2", now - 25 * 3600 * 1000);

      const peers = store.listPublicPeers(windowMs, now);
      const serialized = JSON.stringify(peers);
      expect(serialized).not.toContain("secret-ctx-token");

      const active = peers.find((p) => p.peer_id === "active@im.wechat")!;
      expect(active.window_active).toBe(true);
      expect(active.window_remaining_sec).toBe(23 * 3600);

      const expired = peers.find((p) => p.peer_id === "expired@im.wechat")!;
      expect(expired.window_active).toBe(false);
      expect(expired.window_remaining_sec).toBe(0);
    } finally {
      store.close();
    }
  });
});
