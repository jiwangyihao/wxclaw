import { describe, expect, test } from "bun:test";
import crypto from "node:crypto";
import { detectMediaCategory } from "../src/protocol/cdn.ts";
import { buildPostHeaders } from "../src/protocol/client.ts";
import {
  aesEcbPaddedSize,
  decryptAesEcb,
  encodeAesKeyForWire,
  encryptAesEcb,
  parseAesKey,
} from "../src/protocol/crypto.ts";
import { parseWeixinApiJson, redactSecrets, redactUrl } from "../src/protocol/json.ts";
import { MessageItemType, UploadMediaType } from "../src/protocol/types.ts";

describe("AES-128-ECB crypto & dual key encoding", () => {
  test("round-trips empty, unaligned, 16-byte aligned, and binary buffers", () => {
    const key = crypto.randomBytes(16);
    const samples = [
      Buffer.alloc(0),
      Buffer.from("hello wechat clawbot!", "utf-8"),
      Buffer.alloc(16, 0x41),
      Buffer.alloc(32, 0x7f),
      crypto.randomBytes(4097),
    ];

    for (const sample of samples) {
      const cipher = encryptAesEcb(sample, key);
      expect(cipher.length).toBe(aesEcbPaddedSize(sample.length));
      expect(cipher.length % 16).toBe(0);
      const plain = decryptAesEcb(cipher, key);
      expect(plain.equals(sample)).toBe(true);
    }
  });

  test("decodes raw 16-byte Base64, 32-char ASCII hex Base64, and raw 32-char hex keys", () => {
    const key = Buffer.from("00112233445566778899aabbccddeeff", "hex");

    // 1. Base64 of 16 raw bytes
    const raw16B64 = key.toString("base64");
    expect(parseAesKey(raw16B64).equals(key)).toBe(true);

    // 2. Base64 of 32-char ASCII hex string (official Weixin sender encoding)
    const hex32B64 = encodeAesKeyForWire(key);
    expect(Buffer.from(hex32B64, "base64").toString("ascii")).toBe("00112233445566778899aabbccddeeff");
    expect(parseAesKey(hex32B64).equals(key)).toBe(true);

    // 3. Raw 32-char hex string (image_item.aeskey)
    expect(parseAesKey("00112233445566778899AABBCCDDEEFF", { allowRawHex: true }).equals(key)).toBe(true);
  });

  test("rejects invalid AES key lengths", () => {
    expect(() => parseAesKey(Buffer.from("short").toString("base64"))).toThrow();
    expect(() => parseAesKey("")).toThrow();
  });
});

describe("Lossless uint64 JSON parser", () => {
  test("preserves >53-bit message_id, msg_id, and svr_id without float rounding", () => {
    const raw = `{
      "ret": 0,
      "message_id": 9223372036854775807,
      "msgs": [
        {
          "message_id": 18446744073709551615,
          "item_list": [
            {
              "msg_id": 9007199254740993123,
              "type": 1,
              "text_item": { "text": "literal \\"message_id\\": 9223372036854775807 inside string" },
              "ref_msg": { "svr_id": 9123456789012345678 }
            }
          ]
        }
      ]
    }`;

    const parsed = parseWeixinApiJson<{
      ret: number;
      message_id: string;
      msgs: Array<{
        message_id: string;
        item_list: Array<{
          msg_id: string;
          text_item: { text: string };
          ref_msg: { svr_id: string };
        }>;
      }>;
    }>(raw);

    expect(parsed.ret).toBe(0);
    expect(parsed.message_id).toBe("9223372036854775807");
    expect(parsed.msgs[0].message_id).toBe("18446744073709551615");
    expect(parsed.msgs[0].item_list[0].msg_id).toBe("9007199254740993123");
    expect(parsed.msgs[0].item_list[0].ref_msg.svr_id).toBe("9123456789012345678");
    // Ensure string contents were NOT rewritten
    expect(parsed.msgs[0].item_list[0].text_item.text).toBe(
      'literal "message_id": 9223372036854775807 inside string',
    );
  });

  test("handles already-quoted message_id strings cleanly", () => {
    const raw = '{"ret":0,"message_id":"9123456789012345678"}';
    const parsed = parseWeixinApiJson<{ ret: number; message_id: string }>(raw);
    expect(parsed.message_id).toBe("9123456789012345678");
  });

  test("redacts sensitive tokens and URL query params", () => {
    const sample = '{"bot_token":"secret-tok","context_token":"ctx-123","Authorization":"Bearer abc123"}';
    const redacted = redactSecrets(sample);
    expect(redacted).not.toContain("secret-tok");
    expect(redacted).not.toContain("ctx-123");
    expect(redacted).not.toContain("abc123");

    const url = redactUrl("https://cdn.example/download?encrypted_query_param=secret&ok=1");
    expect(url).not.toContain("secret");
    expect(url).toContain("ok=1");
  });
});

describe("Media category detection", () => {
  test("maps image, video, and arbitrary files to official protocol enums", () => {
    const img = detectMediaCategory("/tmp/chart.PNG");
    expect(img.kind).toBe("image");
    expect(img.uploadMediaType).toBe(UploadMediaType.IMAGE);
    expect(img.messageItemType).toBe(MessageItemType.IMAGE);

    const vid = detectMediaCategory("/tmp/demo.mp4");
    expect(vid.kind).toBe("video");
    expect(vid.uploadMediaType).toBe(UploadMediaType.VIDEO);
    expect(vid.messageItemType).toBe(MessageItemType.VIDEO);

    for (const file of ["/tmp/report.pdf", "/tmp/data.xlsx", "/tmp/archive.zip", "/tmp/audio.mp3", "/tmp/notes.txt"]) {
      const cat = detectMediaCategory(file);
      expect(cat.kind).toBe("file");
      expect(cat.uploadMediaType).toBe(UploadMediaType.FILE);
      expect(cat.messageItemType).toBe(MessageItemType.FILE);
    }
  });

  test("buildPostHeaders conforms to iLink 3.0 and never manually sets Content-Length", () => {
    const hdrs = buildPostHeaders({ token: "test-tok" });
    expect(hdrs["Content-Type"]).toBe("application/json");
    expect(hdrs.AuthorizationType).toBe("ilink_bot_token");
    expect(hdrs.Authorization).toBe("Bearer test-tok");
    expect(hdrs["iLink-App-Id"]).toBe("bot");
    expect(hdrs["iLink-App-ClientVersion"]).toBe("196609");
    expect(hdrs["X-WECHAT-UIN"]).toBeTruthy();
    const lowerKeys = Object.keys(hdrs).map((k) => k.toLowerCase());
    expect(lowerKeys).not.toContain("content-length");
  });
});
