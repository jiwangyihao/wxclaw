import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { loadConfig } from "../src/config.ts";
import { processInboundMessage } from "../src/daemon/inbound.ts";
import { parseWeixinApiJson } from "../src/protocol/json.ts";
import { resolveQuoteFromItems, resolveQuoteFromRawJson } from "../src/protocol/quote.ts";
import { MessageItemType, MessageType, type WeixinMessage } from "../src/protocol/types.ts";
import { WxclawStore } from "../src/store/db.ts";

const tempDirs: string[] = [];

function makeTempStateDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wxclaw-quote-test-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("quote message resolution & precision", () => {
  test("preserves >53-bit ref_msg.message_item.msg_id losslessly and resolves sanitized real iLink shape", async () => {
    const stateDir = makeTempStateDir();
    const config = loadConfig({ stateDir });
    const store = new WxclawStore(config.dbPath);
    try {
      // Seed two adjacent 19-digit uint64 IDs that would collide under IEEE-754 float64
      store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: "9223372036854775806",
        direction: "outbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "Original message ending in 806",
        created_at_ms: 1700000000000,
      });
      store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: "9223372036854775807",
        direction: "outbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "Original message ending in 807",
        created_at_ms: 1700000001000,
      });

      // Sanitized structure matching real iLink 3.0 inbound quote (seq 5490 / 5428 shape):
      // ref_msg only has message_item with type=0 and 19-digit uint64 msg_id, no svr_id/title/text_item.
      const rawWire = `{
        "message_id": 9223372036854775901,
        "from_user_id": "peer-a@im.wechat",
        "message_type": ${MessageType.USER},
        "create_time_ms": 1700000002000,
        "context_token": "ctx-tok-1",
        "item_list": [
          {
            "type": ${MessageItemType.TEXT},
            "create_time_ms": 1700000002000,
            "update_time_ms": 1700000002000,
            "is_completed": true,
            "msg_id": 9223372036854775901,
            "text_item": { "text": "Reply quoting 807" },
            "ref_msg": {
              "message_item": {
                "type": 0,
                "create_time_ms": 1700000001000,
                "update_time_ms": 1700000001000,
                "is_completed": true,
                "msg_id": 9223372036854775807,
                "button_item_list": [],
                "at_bot_username_list": []
              }
            },
            "button_item_list": [],
            "at_bot_username_list": []
          }
        ]
      }`;

      const parsedMsg = parseWeixinApiJson<WeixinMessage>(rawWire);
      const record = await processInboundMessage({
        accountAlias: "main",
        ilinkBotId: "bot-alpha@im.bot",
        msg: parsedMsg,
        config,
        store,
      });

      expect(record).not.toBeNull();
      expect(record!.quote_msg_id).toBe("9223372036854775807");
      expect(record!.quote_text).toBe("Original message ending in 807");

      // Verify persisted directly in DB columns
      const rawRow = store.db
        .query<{ quote_msg_id: string | null; quote_text: string | null }, [number]>(
          "SELECT quote_msg_id, quote_text FROM messages WHERE seq = ?",
        )
        .get(record!.seq);
      expect(rawRow?.quote_msg_id).toBe("9223372036854775807");
      expect(rawRow?.quote_text).toBe("Original message ending in 807");

      // Verify inbox query returns both quote_msg_id and quote_text
      const inbox = store.queryInbox({ account: "main", limit: 10 });
      expect(inbox.messages).toHaveLength(1);
      expect(inbox.messages[0].quote_msg_id).toBe("9223372036854775807");
      expect(inbox.messages[0].quote_text).toBe("Original message ending in 807");
    } finally {
      store.close();
    }
  });

  test("handles no quote, multi-item ref_msg on non-first item, and empty ref_msg skipping", () => {
    expect(resolveQuoteFromItems([{ type: MessageItemType.TEXT, text_item: { text: "plain" } }])).toEqual({
      quoteMsgId: null,
      quoteText: null,
    });

    const multiItems = [
      { type: MessageItemType.TEXT, text_item: { text: "first item without quote" }, ref_msg: {} },
      {
        type: MessageItemType.TEXT,
        text_item: { text: "second item with quote" },
        ref_msg: {
          message_item: {
            type: 0,
            msg_id: "9007199254740993125",
          },
        },
      },
    ];

    const resolved = resolveQuoteFromItems(multiItems, (id) =>
      id === "9007199254740993125" ? "Found original in DB" : null,
    );
    expect(resolved).toEqual({
      quoteMsgId: "9007199254740993125",
      quoteText: "Found original in DB",
    });
  });

  test("prefers DB original text over inline fallbacks, and falls back to title/text_item/media/svr_id when missing", () => {
    // Original DB lookup takes priority over ref_msg.title & message_item.text_item
    const withDbHit = resolveQuoteFromItems(
      [
        {
          type: MessageItemType.TEXT,
          ref_msg: {
            title: "Truncated title",
            message_item: {
              type: MessageItemType.TEXT,
              msg_id: "9123456789012345678",
              text_item: { text: "Inline snippet" },
            },
          },
        },
      ],
      () => "Full original text from DB",
    );
    expect(withDbHit).toEqual({
      quoteMsgId: "9123456789012345678",
      quoteText: "Full original text from DB",
    });

    // When DB lookup misses, fall back to ref_msg.title + message_item.text_item
    const withFallback = resolveQuoteFromItems(
      [
        {
          type: MessageItemType.TEXT,
          ref_msg: {
            title: "Quoted title",
            message_item: {
              type: MessageItemType.TEXT,
              msg_id: "9123456789012345679",
              text_item: { text: "Inline text" },
            },
          },
        },
      ],
      () => null,
    );
    expect(withFallback).toEqual({
      quoteMsgId: "9123456789012345679",
      quoteText: "Quoted title — Inline text",
    });

    // Legacy svr_id format still supported
    const withLegacySvrId = resolveQuoteFromItems(
      [
        {
          type: MessageItemType.TEXT,
          ref_msg: { svr_id: "9123456789012345680" },
        },
      ],
      (id) => (id === "9123456789012345680" ? "Legacy svr_id original" : null),
    );
    expect(withLegacySvrId).toEqual({
      quoteMsgId: "9123456789012345680",
      quoteText: "Legacy svr_id original",
    });

    // Media fallback
    const withImageFallback = resolveQuoteFromItems(
      [
        {
          type: MessageItemType.TEXT,
          ref_msg: {
            message_item: {
              type: MessageItemType.IMAGE,
              msg_id: "9123456789012345681",
            },
          },
        },
      ],
      () => null,
    );
    expect(withImageFallback).toEqual({
      quoteMsgId: "9123456789012345681",
      quoteText: "[image]",
    });
  });

  test("isolates quote lookup strictly by account_alias, ilink_bot_id, and peer_id", async () => {
    const stateDir = makeTempStateDir();
    const config = loadConfig({ stateDir });
    const store = new WxclawStore(config.dbPath);
    try {
      const sharedServerMsgId = "9223372036854775111";
      // Other account
      store.insertMessage({
        account_alias: "work",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: sharedServerMsgId,
        direction: "outbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "SECRET FROM OTHER ACCOUNT",
        created_at_ms: 1700000000000,
      });
      // Same account, different bot
      store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-other@im.bot",
        server_msg_id: "9223372036854775222",
        direction: "outbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "SECRET FROM OTHER BOT",
        created_at_ms: 1700000000001,
      });
      // Same account, same bot, different peer
      store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: "9223372036854775333",
        direction: "outbound",
        peer_id: "peer-other@im.wechat",
        msg_type: "text",
        text: "SECRET FROM OTHER PEER",
        created_at_ms: 1700000000002,
      });

      const makeMsg = (msgId: string, refId: string): WeixinMessage => ({
        message_id: msgId,
        from_user_id: "peer-a@im.wechat",
        message_type: MessageType.USER,
        create_time_ms: 1700000005000,
        item_list: [
          {
            type: MessageItemType.TEXT,
            text_item: { text: "reply" },
            ref_msg: { message_item: { type: 0, msg_id: refId } },
          },
        ],
      });

      const rOtherAcct = await processInboundMessage({
        accountAlias: "main",
        ilinkBotId: "bot-alpha@im.bot",
        msg: makeMsg("9223372036854776001", sharedServerMsgId),
        config,
        store,
      });
      expect(rOtherAcct!.quote_msg_id).toBe(sharedServerMsgId);
      expect(rOtherAcct!.quote_text).toBeNull();

      const rOtherBot = await processInboundMessage({
        accountAlias: "main",
        ilinkBotId: "bot-alpha@im.bot",
        msg: makeMsg("9223372036854776002", "9223372036854775222"),
        config,
        store,
      });
      expect(rOtherBot!.quote_msg_id).toBe("9223372036854775222");
      expect(rOtherBot!.quote_text).toBeNull();

      const rOtherPeer = await processInboundMessage({
        accountAlias: "main",
        ilinkBotId: "bot-alpha@im.bot",
        msg: makeMsg("9223372036854776003", "9223372036854775333"),
        config,
        store,
      });
      expect(rOtherPeer!.quote_msg_id).toBe("9223372036854775333");
      expect(rOtherPeer!.quote_text).toBeNull();
    } finally {
      store.close();
    }
  });

  test("non-destructively hydrates legacy rows with null quote columns and renders in CLI inbox JSON & human output", () => {
    const stateDir = makeTempStateDir();
    const config = loadConfig({ stateDir });
    const store = new WxclawStore(config.dbPath);
    let legacySeq = 0;
    try {
      store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: "9223372036854775400",
        direction: "outbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "Historical original message",
        created_at_ms: 1700000010000,
      });

      const legacyRawJson = JSON.stringify({
        message_id: "9223372036854775401",
        from_user_id: "peer-a@im.wechat",
        message_type: MessageType.USER,
        create_time_ms: 1700000011000,
        item_list: [
          {
            type: MessageItemType.TEXT,
            text_item: { text: "Legacy reply" },
            ref_msg: {
              message_item: {
                type: 0,
                msg_id: "9223372036854775400",
              },
            },
          },
        ],
      });

      const inserted = store.insertMessage({
        account_alias: "main",
        ilink_bot_id: "bot-alpha@im.bot",
        server_msg_id: "9223372036854775401",
        direction: "inbound",
        peer_id: "peer-a@im.wechat",
        msg_type: "text",
        text: "Legacy reply",
        quote_msg_id: null,
        quote_text: null,
        created_at_ms: 1700000011000,
        raw_json: legacyRawJson,
      });
      legacySeq = inserted.seq;
    } finally {
      store.close();
    }

    // Open readonly to guarantee zero writes to historical rows
    const roStore = new WxclawStore(config.dbPath, { readonly: true });
    try {
      const inbox = roStore.queryInbox({ account: "main", limit: 10 });
      expect(inbox.messages).toHaveLength(1);
      expect(inbox.messages[0].quote_msg_id).toBe("9223372036854775400");
      expect(inbox.messages[0].quote_text).toBe("Historical original message");

      const bySeq = roStore.getMessageByIdOrSeq(String(legacySeq), "main");
      expect(bySeq?.quote_msg_id).toBe("9223372036854775400");
      expect(bySeq?.quote_text).toBe("Historical original message");

      // Confirm raw DB columns remained untouched
      const untouched = roStore.db
        .query<{ quote_msg_id: string | null; quote_text: string | null }, [number]>(
          "SELECT quote_msg_id, quote_text FROM messages WHERE seq = ?",
        )
        .get(legacySeq);
      expect(untouched?.quote_msg_id).toBeNull();
      expect(untouched?.quote_text).toBeNull();
    } finally {
      roStore.close();
    }

    // Verify CLI inbox JSON and human-readable output via offline readonly DB fallback
    const cliPath = path.resolve(import.meta.dir, "../src/cli/index.ts");
    const env = { ...process.env, WXCLAW_STATE_DIR: stateDir };

    const jsonRun = Bun.spawnSync([process.execPath, "run", cliPath, "inbox", "--account", "main", "--json"], { env });
    expect(jsonRun.exitCode).toBe(0);
    const jsonOut = JSON.parse(jsonRun.stdout.toString("utf-8"));
    expect(jsonOut.messages[0].quote_msg_id).toBe("9223372036854775400");
    expect(jsonOut.messages[0].quote_text).toBe("Historical original message");

    const humanRun = Bun.spawnSync([process.execPath, "run", cliPath, "inbox", "--account", "main"], { env });
    expect(humanRun.exitCode).toBe(0);
    const humanOut = humanRun.stdout.toString("utf-8");
    expect(humanOut).toContain("> quote: Historical original message");
  });

  test("resolveQuoteFromRawJson handles unquoted >53-bit integer in raw_json losslessly", () => {
    const raw = '{"item_list":[{"ref_msg":{"message_item":{"type":0,"msg_id":9223372036854775805}}}]}';
    const res = resolveQuoteFromRawJson(raw, (id) => (id === "9223372036854775805" ? "Exact big int match" : null));
    expect(res).toEqual({
      quoteMsgId: "9223372036854775805",
      quoteText: "Exact big int match",
    });
  });
});
