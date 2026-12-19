import { Database } from "bun:sqlite";
import crypto from "node:crypto";
import path from "node:path";
import { ensureStateDirSync } from "./credentials.ts";
import { resolveQuoteFromRawJson } from "../protocol/quote.ts";

export type SendPriority = "normal" | "urgent";
export type PushTokenScope = "send_text" | "send_file";

export interface PushTokenPublic {
  token_id: string;
  account: string;
  peer_id: string;
  scopes: PushTokenScope[];
  priority: SendPriority;
  max_uses: number | null;
  used_count: number;
  uses_remaining: number | null;
  expires_at_ms: number;
  expires_at: string;
  revoked_at_ms: number | null;
  label: string;
  created_at_ms: number;
  last_used_at_ms: number | null;
  active: boolean;
  status: "active" | "expired" | "revoked" | "exhausted";
}

export interface CreatePushTokenInput {
  account_alias: string;
  peer_id: string;
  scopes?: PushTokenScope[];
  priority?: SendPriority;
  max_uses?: number | null;
  ttl_ms: number;
  label?: string;
  nowMs?: number;
}

export interface CreatedPushTokenResult {
  token: string;
  record: PushTokenPublic;
}

export type PushTokenAuthResult =
  | { ok: true; record: PushTokenPublic }
  | { ok: false; code: "invalid_token" | "token_revoked" | "token_expired" | "token_exhausted"; error: string };

interface PushTokenRow {
  token_id: string;
  token_hash: string;
  account_alias: string;
  peer_id: string;
  scopes: string;
  priority: string;
  max_uses: number | null;
  used_count: number;
  expires_at_ms: number;
  revoked_at_ms: number | null;
  label: string;
  created_at_ms: number;
  last_used_at_ms: number | null;
}

export interface PeerRecord {
  account_alias: string;
  peer_id: string;
  latest_context_token: string | null;
  last_inbound_at_ms: number | null;
  last_outbound_at_ms: number | null;
  is_owner: number;
}

export interface PeerPublicStatus {
  account: string;
  peer_id: string;
  is_owner: boolean;
  has_context_token: boolean;
  last_inbound_at_ms: number | null;
  last_outbound_at_ms: number | null;
  window_remaining_sec: number;
  window_active: boolean;
}

export interface AttachmentRecord {
  id: number;
  msg_seq: number;
  kind: string;
  original_name: string;
  mime_type: string;
  size_bytes: number;
  local_path: string;
  sha256: string;
  status: string;
  error: string | null;
}

export interface MessageRecord {
  seq: number;
  account: string;
  ilink_bot_id: string;
  server_msg_id: string | null;
  client_id: string | null;
  direction: "inbound" | "outbound";
  peer_id: string;
  msg_type: string;
  text: string;
  quote_msg_id: string | null;
  quote_text: string | null;
  created_at_ms: number;
  attachments: AttachmentRecord[];
}

export interface FileEntry extends AttachmentRecord {
  account: string;
  ilink_bot_id: string;
  peer_id: string;
  server_msg_id: string | null;
  created_at_ms: number;
  direction: string;
}

export interface DeliveryLogInput {
  account_alias: string;
  ilink_bot_id?: string;
  agent_name: string;
  peer_id: string;
  item_type: string;
  client_id: string;
  server_msg_id?: string | null;
  file_path?: string | null;
  ret?: number | null;
  errmsg?: string | null;
  delivery_status: string;
  created_at_ms?: number;
}

export interface CircuitBreakerState {
  tripped: boolean;
  reason?: string;
  tripped_at_ms?: number;
  last_agent?: string;
  last_peer?: string;
}

export interface AccountStats {
  messages_count: number;
  inbound_count: number;
  outbound_count: number;
  attachments_count: number;
}

interface MessageRow {
  seq: number;
  account_alias: string;
  ilink_bot_id: string;
  server_msg_id: string | null;
  client_id: string | null;
  direction: "inbound" | "outbound";
  peer_id: string;
  msg_type: string;
  text: string;
  quote_msg_id: string | null;
  quote_text: string | null;
  created_at_ms: number;
  quote_fallback_raw_json?: string | null;
}

const MESSAGE_SELECT_COLUMNS =
  "seq, account_alias, ilink_bot_id, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms, CASE WHEN (quote_msg_id IS NULL OR quote_text IS NULL) AND raw_json LIKE '%ref_msg%' THEN raw_json ELSE NULL END AS quote_fallback_raw_json";

const SCHEMA_VERSION = 3;

export function hashPushToken(rawToken: string): string {
  return crypto.createHash("sha256").update(rawToken, "utf8").digest("hex");
}

function timingSafeHexEqual(aHex: string, bHex: string): boolean {
  const aBuf = Buffer.from(aHex, "hex");
  const bBuf = Buffer.from(bHex, "hex");
  if (aBuf.length !== bBuf.length || aBuf.length === 0) return false;
  return crypto.timingSafeEqual(aBuf, bBuf);
}

export class WxclawStore {
  readonly db: Database;

  constructor(dbPath: string, opts?: { readonly?: boolean }) {
    if (!opts?.readonly) {
      ensureStateDirSync(path.dirname(dbPath));
    }
    this.db = new Database(dbPath, {
      readonly: opts?.readonly ?? false,
      create: !(opts?.readonly ?? false),
    });
    this.db.exec("PRAGMA busy_timeout = 5000;");
    if (!opts?.readonly) {
      this.db.exec("PRAGMA journal_mode = WAL;");
      this.db.exec("PRAGMA synchronous = NORMAL;");
      this.db.exec("PRAGMA foreign_keys = ON;");
      this.migrate();
    }
  }

  private hasTable(name: string): boolean {
    const row = this.db
      .query<{ name: string }, [string]>("SELECT name FROM sqlite_master WHERE type='table' AND name=?")
      .get(name);
    return Boolean(row);
  }

  private hasColumn(table: string, col: string): boolean {
    const rows = this.db.query<{ name: string }, []>(`PRAGMA table_info(${table})`).all();
    return rows.some((r) => r.name === col);
  }

  private migrate(): void {
    const uv = this.db.query<{ user_version: number }, []>("PRAGMA user_version").get()?.user_version ?? 0;

    if (
      uv >= SCHEMA_VERSION &&
      this.hasTable("messages") &&
      this.hasColumn("messages", "account_alias") &&
      this.hasTable("push_tokens")
    ) {
      return;
    }

    // Check if migrating from legacy v1 single-account schema
    const isLegacyV1 = this.hasTable("messages") && !this.hasColumn("messages", "account_alias");

    if (isLegacyV1) {
      this.migrateFromV1();
    } else if (!this.hasTable("messages")) {
      this.createV2Schema();
    }

    this.createPushTokensSchema();
    this.db.exec(`PRAGMA user_version = ${SCHEMA_VERSION};`);
  }

  private createPushTokensSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS push_tokens (
        token_id TEXT PRIMARY KEY,
        token_hash TEXT NOT NULL UNIQUE,
        account_alias TEXT NOT NULL,
        peer_id TEXT NOT NULL,
        scopes TEXT NOT NULL,
        priority TEXT NOT NULL DEFAULT 'normal',
        max_uses INTEGER,
        used_count INTEGER NOT NULL DEFAULT 0,
        expires_at_ms INTEGER NOT NULL,
        revoked_at_ms INTEGER,
        label TEXT NOT NULL DEFAULT '',
        created_at_ms INTEGER NOT NULL,
        last_used_at_ms INTEGER
      );

      CREATE INDEX IF NOT EXISTS idx_push_tokens_account ON push_tokens(account_alias, created_at_ms);
      CREATE INDEX IF NOT EXISTS idx_push_tokens_expires ON push_tokens(expires_at_ms);
    `);
  }

  private createV2Schema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS peers (
        account_alias TEXT NOT NULL,
        peer_id TEXT NOT NULL,
        latest_context_token TEXT,
        last_inbound_at_ms INTEGER,
        last_outbound_at_ms INTEGER,
        is_owner INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (account_alias, peer_id)
      );

      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        account_alias TEXT NOT NULL DEFAULT 'main',
        ilink_bot_id TEXT NOT NULL DEFAULT '',
        server_msg_id TEXT,
        client_id TEXT,
        direction TEXT NOT NULL,
        peer_id TEXT NOT NULL,
        msg_type TEXT NOT NULL,
        text TEXT NOT NULL DEFAULT '',
        quote_msg_id TEXT,
        quote_text TEXT,
        created_at_ms INTEGER NOT NULL,
        raw_json TEXT,
        UNIQUE(account_alias, server_msg_id)
      );

      CREATE INDEX IF NOT EXISTS idx_messages_account_seq ON messages(account_alias, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_peer_seq ON messages(peer_id, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_dir_seq ON messages(direction, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at_ms);

      CREATE TABLE IF NOT EXISTS attachments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        msg_seq INTEGER NOT NULL REFERENCES messages(seq) ON DELETE CASCADE,
        kind TEXT NOT NULL,
        original_name TEXT NOT NULL,
        mime_type TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        local_path TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        status TEXT NOT NULL,
        error TEXT
      );

      CREATE INDEX IF NOT EXISTS idx_attachments_msg_seq ON attachments(msg_seq);

      CREATE TABLE IF NOT EXISTS agent_cursors (
        agent_name TEXT NOT NULL,
        account_scope TEXT NOT NULL DEFAULT '',
        last_acked_seq INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (agent_name, account_scope)
      );

      CREATE TABLE IF NOT EXISTS delivery_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        account_alias TEXT NOT NULL DEFAULT 'main',
        ilink_bot_id TEXT NOT NULL DEFAULT '',
        agent_name TEXT NOT NULL,
        peer_id TEXT NOT NULL,
        item_type TEXT NOT NULL,
        client_id TEXT NOT NULL,
        server_msg_id TEXT,
        file_path TEXT,
        ret INTEGER,
        errmsg TEXT,
        delivery_status TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_delivery_log_acct_created ON delivery_log(account_alias, created_at_ms);

      CREATE TABLE IF NOT EXISTS kv_state (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
    `);
  }

  private migrateFromV1(): void {
    this.db.exec("PRAGMA foreign_keys = OFF;");
    try {
      this.db.exec("BEGIN TRANSACTION;");

      this.db.exec(`
        ALTER TABLE peers RENAME TO peers_v1;
        ALTER TABLE messages RENAME TO messages_v1;
        ALTER TABLE attachments RENAME TO attachments_v1;
        ALTER TABLE agent_cursors RENAME TO agent_cursors_v1;
        ALTER TABLE delivery_log RENAME TO delivery_log_v1;
      `);

      this.createV2Schema();

      this.db.exec(`
        INSERT INTO peers (account_alias, peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner)
        SELECT 'main', peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner FROM peers_v1;

        INSERT INTO messages (seq, account_alias, ilink_bot_id, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms, raw_json)
        SELECT seq, 'main', '', server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms, raw_json FROM messages_v1;

        INSERT INTO attachments (id, msg_seq, kind, original_name, mime_type, size_bytes, local_path, sha256, status, error)
        SELECT id, msg_seq, kind, original_name, mime_type, size_bytes, local_path, sha256, status, error FROM attachments_v1;

        INSERT INTO agent_cursors (agent_name, account_scope, last_acked_seq, updated_at_ms)
        SELECT agent_name, '', last_acked_seq, updated_at_ms FROM agent_cursors_v1;

        INSERT INTO delivery_log (id, account_alias, ilink_bot_id, agent_name, peer_id, item_type, client_id, server_msg_id, file_path, ret, errmsg, delivery_status, created_at_ms)
        SELECT id, 'main', '', agent_name, peer_id, item_type, client_id, server_msg_id, file_path, ret, errmsg, delivery_status, created_at_ms FROM delivery_log_v1;

        INSERT OR IGNORE INTO kv_state (key, value)
        SELECT 'get_updates_buf:main', value FROM kv_state WHERE key = 'get_updates_buf';

        INSERT OR IGNORE INTO kv_state (key, value)
        SELECT 'circuit_breaker:main', value FROM kv_state WHERE key = 'circuit_breaker';

        DROP TABLE peers_v1;
        DROP TABLE attachments_v1;
        DROP TABLE messages_v1;
        DROP TABLE agent_cursors_v1;
        DROP TABLE delivery_log_v1;
      `);

      this.db.exec(`PRAGMA user_version = ${SCHEMA_VERSION};`);
      this.db.exec("COMMIT;");
    } catch (err) {
      this.db.exec("ROLLBACK;");
      throw err;
    } finally {
      this.db.exec("PRAGMA foreign_keys = ON;");
    }
  }

  close(): void {
    this.db.close();
  }

  // ---- KV State (per-account namespaced) ----

  getKv(key: string): string | null {
    const row = this.db.query<{ value: string }, [string]>("SELECT value FROM kv_state WHERE key = ?").get(key);
    return row?.value ?? null;
  }

  setKv(key: string, value: string): void {
    this.db
      .query("INSERT INTO kv_state (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value")
      .run(key, value);
  }

  deleteKv(key: string): void {
    this.db.query("DELETE FROM kv_state WHERE key = ?").run(key);
  }

  getUpdatesBuf(accountAlias: string): string {
    return this.getKv(`get_updates_buf:${accountAlias}`) ?? "";
  }

  setUpdatesBuf(accountAlias: string, buf: string): void {
    if (buf) {
      this.setKv(`get_updates_buf:${accountAlias}`, buf);
    }
  }

  getCircuitBreaker(accountAlias: string): CircuitBreakerState {
    const raw = this.getKv(`circuit_breaker:${accountAlias}`);
    if (!raw) return { tripped: false };
    try {
      const parsed = JSON.parse(raw) as CircuitBreakerState;
      return {
        tripped: Boolean(parsed.tripped),
        reason: parsed.reason,
        tripped_at_ms: parsed.tripped_at_ms,
        last_agent: parsed.last_agent,
        last_peer: parsed.last_peer,
      };
    } catch {
      return { tripped: false };
    }
  }

  setCircuitBreaker(accountAlias: string, state: CircuitBreakerState): void {
    this.setKv(`circuit_breaker:${accountAlias}`, JSON.stringify(state));
  }

  resetCircuitBreaker(accountAlias: string): void {
    this.setCircuitBreaker(accountAlias, { tripped: false });
  }

  // ---- Peers (keyed by account_alias + peer_id) ----

  upsertOwnerPeer(accountAlias: string, peerId: string): void {
    if (!accountAlias || !peerId) return;
    this.db
      .query(
        `INSERT INTO peers (account_alias, peer_id, is_owner) VALUES (?, ?, 1)
         ON CONFLICT(account_alias, peer_id) DO UPDATE SET is_owner = 1`,
      )
      .run(accountAlias, peerId);
  }

  upsertPeerInbound(
    accountAlias: string,
    peerId: string,
    contextToken: string | undefined,
    timestampMs: number,
  ): void {
    if (!accountAlias || !peerId) return;
    const token = contextToken?.trim() || null;
    this.db
      .query(
        `INSERT INTO peers (account_alias, peer_id, latest_context_token, last_inbound_at_ms, is_owner)
         VALUES (?, ?, ?, ?, 0)
         ON CONFLICT(account_alias, peer_id) DO UPDATE SET
           latest_context_token = COALESCE(excluded.latest_context_token, peers.latest_context_token),
           last_inbound_at_ms = CASE
             WHEN peers.last_inbound_at_ms IS NULL OR excluded.last_inbound_at_ms >= peers.last_inbound_at_ms
             THEN excluded.last_inbound_at_ms
             ELSE peers.last_inbound_at_ms
           END`,
      )
      .run(accountAlias, peerId, token, timestampMs);
  }

  markPeerOutbound(accountAlias: string, peerId: string, timestampMs: number): void {
    if (!accountAlias || !peerId) return;
    this.db
      .query(
        `INSERT INTO peers (account_alias, peer_id, last_outbound_at_ms, is_owner)
         VALUES (?, ?, ?, 0)
         ON CONFLICT(account_alias, peer_id) DO UPDATE SET last_outbound_at_ms = excluded.last_outbound_at_ms`,
      )
      .run(accountAlias, peerId, timestampMs);
  }

  getPeer(accountAlias: string, peerId: string): PeerRecord | null {
    return (
      this.db
        .query<PeerRecord, [string, string]>(
          `SELECT account_alias, peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner
           FROM peers WHERE account_alias = ? AND peer_id = ?`,
        )
        .get(accountAlias, peerId) ?? null
    );
  }

  listRawPeers(accountAlias?: string): PeerRecord[] {
    if (accountAlias) {
      return this.db
        .query<PeerRecord, [string]>(
          `SELECT account_alias, peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner
           FROM peers WHERE account_alias = ?
           ORDER BY COALESCE(last_inbound_at_ms, 0) DESC, is_owner DESC`,
        )
        .all(accountAlias);
    }
    return this.db
      .query<PeerRecord, []>(
        `SELECT account_alias, peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner
         FROM peers ORDER BY COALESCE(last_inbound_at_ms, 0) DESC, is_owner DESC`,
      )
      .all();
  }

  listPublicPeers(activeWindowMs: number, opts?: { account?: string; nowMs?: number }): PeerPublicStatus[] {
    const nowMs = opts?.nowMs ?? Date.now();
    return this.listRawPeers(opts?.account).map((p) => {
      const hasToken = Boolean(p.latest_context_token);
      const elapsed = p.last_inbound_at_ms != null ? Math.max(0, nowMs - p.last_inbound_at_ms) : Infinity;
      const remainingMs = hasToken && Number.isFinite(elapsed) ? Math.max(0, activeWindowMs - elapsed) : 0;
      return {
        account: p.account_alias,
        peer_id: p.peer_id,
        is_owner: p.is_owner === 1,
        has_context_token: hasToken,
        last_inbound_at_ms: p.last_inbound_at_ms,
        last_outbound_at_ms: p.last_outbound_at_ms,
        window_remaining_sec: Math.floor(remainingMs / 1000),
        window_active: hasToken && remainingMs > 0,
      };
    });
  }

  // ---- Messages & Attachments ----

  insertMessage(input: {
    account_alias: string;
    ilink_bot_id?: string;
    server_msg_id?: string | null;
    client_id?: string | null;
    direction: "inbound" | "outbound";
    peer_id: string;
    msg_type: string;
    text: string;
    quote_msg_id?: string | null;
    quote_text?: string | null;
    created_at_ms: number;
    raw_json?: string | null;
  }): { seq: number; inserted: boolean } {
    if (input.server_msg_id) {
      const existing = this.db
        .query<{ seq: number }, [string, string]>(
          "SELECT seq FROM messages WHERE account_alias = ? AND server_msg_id = ?",
        )
        .get(input.account_alias, input.server_msg_id);
      if (existing) {
        return { seq: existing.seq, inserted: false };
      }
    }

    const res = this.db
      .query(
        `INSERT INTO messages (account_alias, ilink_bot_id, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms, raw_json)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        input.account_alias,
        input.ilink_bot_id ?? "",
        input.server_msg_id ?? null,
        input.client_id ?? null,
        input.direction,
        input.peer_id,
        input.msg_type,
        input.text,
        input.quote_msg_id ?? null,
        input.quote_text ?? null,
        input.created_at_ms,
        input.raw_json ?? null,
      );
    return { seq: Number(res.lastInsertRowid), inserted: true };
  }

  insertAttachment(input: Omit<AttachmentRecord, "id">): AttachmentRecord {
    const res = this.db
      .query(
        `INSERT INTO attachments (msg_seq, kind, original_name, mime_type, size_bytes, local_path, sha256, status, error)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        input.msg_seq,
        input.kind,
        input.original_name,
        input.mime_type,
        input.size_bytes,
        input.local_path,
        input.sha256,
        input.status,
        input.error,
      );
    return { id: Number(res.lastInsertRowid), ...input };
  }

  getAttachmentsForSeqs(seqs: number[]): Map<number, AttachmentRecord[]> {
    const map = new Map<number, AttachmentRecord[]>();
    if (seqs.length === 0) return map;
    const placeholders = seqs.map(() => "?").join(",");
    const rows = this.db
      .query<AttachmentRecord, number[]>(
        `SELECT id, msg_seq, kind, original_name, mime_type, size_bytes, local_path, sha256, status, error
         FROM attachments WHERE msg_seq IN (${placeholders}) ORDER BY id ASC`,
      )
      .all(...seqs);
    for (const row of rows) {
      const list = map.get(row.msg_seq) ?? [];
      list.push(row);
      map.set(row.msg_seq, list);
    }
    return map;
  }

  private hydrateMessages(rows: MessageRow[]): MessageRecord[] {
    const attMap = this.getAttachmentsForSeqs(rows.map((r) => r.seq));
    return rows.map((r) => {
      let quoteMsgId = r.quote_msg_id;
      let quoteText = r.quote_text;
      if ((!quoteMsgId || !quoteText) && r.quote_fallback_raw_json) {
        const resolved = resolveQuoteFromRawJson(r.quote_fallback_raw_json, (serverMsgId) =>
          this.getMessageTextByServerId(r.account_alias, serverMsgId, r.ilink_bot_id, r.peer_id),
        );
        quoteMsgId = quoteMsgId ?? resolved.quoteMsgId;
        quoteText = quoteText ?? resolved.quoteText;
      } else if (quoteMsgId && !quoteText) {
        quoteText = this.getMessageTextByServerId(r.account_alias, quoteMsgId, r.ilink_bot_id, r.peer_id);
      }
      return {
        seq: r.seq,
        account: r.account_alias,
        ilink_bot_id: r.ilink_bot_id,
        server_msg_id: r.server_msg_id,
        client_id: r.client_id,
        direction: r.direction,
        peer_id: r.peer_id,
        msg_type: r.msg_type,
        text: r.text,
        quote_msg_id: quoteMsgId,
        quote_text: quoteText,
        created_at_ms: r.created_at_ms,
        attachments: attMap.get(r.seq) ?? [],
      };
    });
  }

  getMessageByIdOrSeq(idOrSeq: string, accountAlias?: string): MessageRecord | null {
    const trimmed = idOrSeq.trim();
    if (!trimmed) return null;

    let row: MessageRow | null = null;
    if (accountAlias) {
      row =
        this.db
          .query<MessageRow, [string, string]>(
            `SELECT ${MESSAGE_SELECT_COLUMNS}
             FROM messages WHERE account_alias = ? AND server_msg_id = ?`,
          )
          .get(accountAlias, trimmed) ?? null;
    } else {
      row =
        this.db
          .query<MessageRow, [string]>(
            `SELECT ${MESSAGE_SELECT_COLUMNS}
             FROM messages WHERE server_msg_id = ? ORDER BY seq DESC LIMIT 1`,
          )
          .get(trimmed) ?? null;
    }

    if (!row && /^\d+$/.test(trimmed)) {
      const seqNum = Number.parseInt(trimmed, 10);
      if (Number.isSafeInteger(seqNum)) {
        row =
          this.db
            .query<MessageRow, [number]>(
              `SELECT ${MESSAGE_SELECT_COLUMNS}
               FROM messages WHERE seq = ?`,
            )
            .get(seqNum) ?? null;
      }
    }

    if (!row) return null;
    return this.hydrateMessages([row])[0] ?? null;
  }

  getMessageTextByServerId(
    accountAlias: string,
    serverMsgId: string,
    ilinkBotId?: string,
    peerId?: string,
  ): string | null {
    let row: { text: string; msg_type: string } | null | undefined;
    if (ilinkBotId !== undefined && peerId !== undefined) {
      row = this.db
        .query<{ text: string; msg_type: string }, [string, string, string, string]>(
          "SELECT text, msg_type FROM messages WHERE account_alias = ? AND ilink_bot_id = ? AND peer_id = ? AND server_msg_id = ? ORDER BY seq DESC LIMIT 1",
        )
        .get(accountAlias, ilinkBotId, peerId, serverMsgId);
    } else if (ilinkBotId !== undefined) {
      row = this.db
        .query<{ text: string; msg_type: string }, [string, string, string]>(
          "SELECT text, msg_type FROM messages WHERE account_alias = ? AND ilink_bot_id = ? AND server_msg_id = ? ORDER BY seq DESC LIMIT 1",
        )
        .get(accountAlias, ilinkBotId, serverMsgId);
    } else {
      row = this.db
        .query<{ text: string; msg_type: string }, [string, string]>(
          "SELECT text, msg_type FROM messages WHERE account_alias = ? AND server_msg_id = ? ORDER BY seq DESC LIMIT 1",
        )
        .get(accountAlias, serverMsgId);
    }
    if (!row) return null;
    return row.text.trim() ? row.text : `[${row.msg_type}]`;
  }

  // ---- Agent Cursors & Inbox ----

  getAgentCursor(agentName: string, accountScope = ""): number {
    const row = this.db
      .query<{ last_acked_seq: number }, [string, string]>(
        "SELECT last_acked_seq FROM agent_cursors WHERE agent_name = ? AND account_scope = ?",
      )
      .get(agentName, accountScope);
    return row?.last_acked_seq ?? 0;
  }

  ackCursor(
    agentName: string,
    upToIdOrSeq: string,
    accountAlias?: string,
  ): { agent_name: string; account: string | null; last_acked_seq: number } {
    const scope = accountAlias?.trim() ?? "";
    const msg = this.getMessageByIdOrSeq(upToIdOrSeq, scope || undefined);
    let targetSeq: number;
    if (msg) {
      targetSeq = msg.seq;
    } else if (/^\d+$/.test(upToIdOrSeq.trim())) {
      targetSeq = Number.parseInt(upToIdOrSeq.trim(), 10);
    } else {
      throw new Error(`Cannot resolve message id or seq: ${upToIdOrSeq}`);
    }

    const now = Date.now();
    this.db
      .query(
        `INSERT INTO agent_cursors (agent_name, account_scope, last_acked_seq, updated_at_ms)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(agent_name, account_scope) DO UPDATE SET
           last_acked_seq = MAX(agent_cursors.last_acked_seq, excluded.last_acked_seq),
           updated_at_ms = excluded.updated_at_ms`,
      )
      .run(agentName, scope, targetSeq, now);

    return {
      agent_name: agentName,
      account: scope || null,
      last_acked_seq: this.getAgentCursor(agentName, scope),
    };
  }

  queryInbox(params: {
    account?: string;
    cursor?: string;
    unread?: boolean;
    limit?: number;
    peer?: string;
    sinceMs?: number;
    includeOutbound?: boolean;
  }): { messages: MessageRecord[]; account: string | null; cursor_seq: number | null; latest_seq: number } {
    const conditions: string[] = [];
    const args: Array<string | number> = [];
    const scope = params.account?.trim() || "";

    if (!params.includeOutbound) {
      conditions.push("direction = 'inbound'");
    }

    if (scope) {
      conditions.push("account_alias = ?");
      args.push(scope);
    }

    let cursorSeq: number | null = null;
    if (params.cursor) {
      cursorSeq = this.getAgentCursor(params.cursor, scope);
      if (params.unread) {
        conditions.push("seq > ?");
        args.push(cursorSeq);
      }
    }

    if (params.peer) {
      conditions.push("peer_id = ?");
      args.push(params.peer);
    }

    if (params.sinceMs != null) {
      conditions.push("created_at_ms >= ?");
      args.push(params.sinceMs);
    }

    const where = conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(params.limit ?? 50, 500));

    let rows: MessageRow[];
    if (params.cursor && params.unread) {
      rows = this.db
        .query<MessageRow, Array<string | number>>(
          `SELECT ${MESSAGE_SELECT_COLUMNS}
           FROM messages ${where} ORDER BY seq ASC LIMIT ?`,
        )
        .all(...args, limit);
    } else {
      rows = this.db
        .query<MessageRow, Array<string | number>>(
          `SELECT ${MESSAGE_SELECT_COLUMNS}
           FROM messages ${where} ORDER BY seq DESC LIMIT ?`,
        )
        .all(...args, limit)
        .reverse();
    }

    const maxRow = scope
      ? this.db
          .query<{ max_seq: number | null }, [string]>(
            "SELECT MAX(seq) AS max_seq FROM messages WHERE account_alias = ?",
          )
          .get(scope)
      : this.db.query<{ max_seq: number | null }, []>("SELECT MAX(seq) AS max_seq FROM messages").get();

    return {
      messages: this.hydrateMessages(rows),
      account: scope || null,
      cursor_seq: cursorSeq,
      latest_seq: maxRow?.max_seq ?? 0,
    };
  }

  listFiles(params: { account?: string; limit?: number; peer?: string; sinceMs?: number }): FileEntry[] {
    const conditions: string[] = [];
    const args: Array<string | number> = [];

    if (params.account?.trim()) {
      conditions.push("m.account_alias = ?");
      args.push(params.account.trim());
    }
    if (params.peer) {
      conditions.push("m.peer_id = ?");
      args.push(params.peer);
    }
    if (params.sinceMs != null) {
      conditions.push("m.created_at_ms >= ?");
      args.push(params.sinceMs);
    }

    const where = conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(params.limit ?? 50, 500));

    interface FileRow extends AttachmentRecord {
      account_alias: string;
      ilink_bot_id: string;
      peer_id: string;
      server_msg_id: string | null;
      created_at_ms: number;
      direction: string;
    }

    const rows = this.db
      .query<FileRow, Array<string | number>>(
        `SELECT a.id, a.msg_seq, a.kind, a.original_name, a.mime_type, a.size_bytes,
                a.local_path, a.sha256, a.status, a.error,
                m.account_alias, m.ilink_bot_id, m.peer_id, m.server_msg_id, m.created_at_ms, m.direction
         FROM attachments a
         JOIN messages m ON m.seq = a.msg_seq
         ${where}
         ORDER BY a.id DESC
         LIMIT ?`,
      )
      .all(...args, limit);

    return rows.map((r) => ({
      id: r.id,
      msg_seq: r.msg_seq,
      kind: r.kind,
      original_name: r.original_name,
      mime_type: r.mime_type,
      size_bytes: r.size_bytes,
      local_path: r.local_path,
      sha256: r.sha256,
      status: r.status,
      error: r.error,
      account: r.account_alias,
      ilink_bot_id: r.ilink_bot_id,
      peer_id: r.peer_id,
      server_msg_id: r.server_msg_id,
      created_at_ms: r.created_at_ms,
      direction: r.direction,
    }));
  }

  // ---- Delivery Log & Stats ----

  insertDeliveryLog(entry: DeliveryLogInput): void {
    this.db
      .query(
        `INSERT INTO delivery_log (account_alias, ilink_bot_id, agent_name, peer_id, item_type, client_id, server_msg_id, file_path, ret, errmsg, delivery_status, created_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        entry.account_alias,
        entry.ilink_bot_id ?? "",
        entry.agent_name,
        entry.peer_id,
        entry.item_type,
        entry.client_id,
        entry.server_msg_id ?? null,
        entry.file_path ?? null,
        entry.ret ?? null,
        entry.errmsg ?? null,
        entry.delivery_status,
        entry.created_at_ms ?? Date.now(),
      );
  }

  getRecentDeliveryTimestamps(accountAlias: string, windowMs: number, nowMs = Date.now()): number[] {
    const cutoff = nowMs - windowMs;
    const rows = this.db
      .query<{ created_at_ms: number }, [string, number]>(
        `SELECT created_at_ms FROM delivery_log
         WHERE account_alias = ? AND created_at_ms >= ? AND delivery_status IN ('delivered', 'silent_drop_suspected')
         ORDER BY created_at_ms ASC`,
      )
      .all(accountAlias, cutoff);
    return rows.map((r) => r.created_at_ms);
  }

  getStats(accountAlias?: string): AccountStats {
    if (accountAlias) {
      const total =
        this.db
          .query<{ c: number }, [string]>("SELECT COUNT(*) AS c FROM messages WHERE account_alias = ?")
          .get(accountAlias)?.c ?? 0;
      const inbound =
        this.db
          .query<{ c: number }, [string]>(
            "SELECT COUNT(*) AS c FROM messages WHERE account_alias = ? AND direction = 'inbound'",
          )
          .get(accountAlias)?.c ?? 0;
      const outbound =
        this.db
          .query<{ c: number }, [string]>(
            "SELECT COUNT(*) AS c FROM messages WHERE account_alias = ? AND direction = 'outbound'",
          )
          .get(accountAlias)?.c ?? 0;
      const attachments =
        this.db
          .query<{ c: number }, [string]>(
            `SELECT COUNT(*) AS c FROM attachments a
             JOIN messages m ON m.seq = a.msg_seq
             WHERE m.account_alias = ?`,
          )
          .get(accountAlias)?.c ?? 0;
      return {
        messages_count: total,
        inbound_count: inbound,
        outbound_count: outbound,
        attachments_count: attachments,
      };
    }

    const total = this.db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM messages").get()?.c ?? 0;
    const inbound =
      this.db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM messages WHERE direction = 'inbound'").get()?.c ?? 0;
    const outbound =
      this.db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM messages WHERE direction = 'outbound'").get()?.c ?? 0;
    const attachments = this.db.query<{ c: number }, []>("SELECT COUNT(*) AS c FROM attachments").get()?.c ?? 0;
    return {
      messages_count: total,
      inbound_count: inbound,
      outbound_count: outbound,
      attachments_count: attachments,
    };
  }

  // ---- Scoped Short-Lived Push Capability Tokens ----

  private hydratePushToken(row: PushTokenRow, nowMs = Date.now()): PushTokenPublic {
    let parsedScopes: PushTokenScope[] = [];
    try {
      const arr = JSON.parse(row.scopes) as unknown;
      if (Array.isArray(arr)) {
        parsedScopes = arr.filter(
          (s): s is PushTokenScope => s === "send_text" || s === "send_file",
        );
      }
    } catch {
      parsedScopes = [];
    }

    const maxUses = row.max_uses != null && row.max_uses > 0 ? row.max_uses : null;
    const usesRemaining = maxUses != null ? Math.max(0, maxUses - row.used_count) : null;
    const priority: SendPriority = row.priority === "urgent" ? "urgent" : "normal";

    let status: PushTokenPublic["status"] = "active";
    if (row.revoked_at_ms != null) {
      status = "revoked";
    } else if (nowMs >= row.expires_at_ms) {
      status = "expired";
    } else if (maxUses != null && row.used_count >= maxUses) {
      status = "exhausted";
    }

    return {
      token_id: row.token_id,
      account: row.account_alias,
      peer_id: row.peer_id,
      scopes: parsedScopes,
      priority,
      max_uses: maxUses,
      used_count: row.used_count,
      uses_remaining: usesRemaining,
      expires_at_ms: row.expires_at_ms,
      expires_at: new Date(row.expires_at_ms).toISOString(),
      revoked_at_ms: row.revoked_at_ms,
      label: row.label,
      created_at_ms: row.created_at_ms,
      last_used_at_ms: row.last_used_at_ms,
      active: status === "active",
      status,
    };
  }

  createPushToken(input: CreatePushTokenInput): CreatedPushTokenResult {
    const nowMs = input.nowMs ?? Date.now();
    const ttlMs = Math.floor(input.ttl_ms);
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
      throw new Error("Token TTL must be a positive duration.");
    }
    const scopes: PushTokenScope[] =
      input.scopes && input.scopes.length > 0
        ? [...new Set(input.scopes)]
        : ["send_text", "send_file"];
    if (scopes.length === 0) {
      throw new Error("At least one valid scope (send_text, send_file) is required.");
    }
    const priority: SendPriority = input.priority === "urgent" ? "urgent" : "normal";
    const maxUses =
      input.max_uses === undefined
        ? 5
        : input.max_uses === null || input.max_uses <= 0
          ? null
          : Math.floor(input.max_uses);
    const label = (input.label ?? "").trim().slice(0, 128);

    const tokenId = `ptk_${crypto.randomBytes(4).toString("hex")}`;
    const rawToken = `wxp_${crypto.randomBytes(32).toString("base64url")}`;
    const tokenHash = hashPushToken(rawToken);
    const expiresAtMs = nowMs + ttlMs;

    this.db
      .query(
        `INSERT INTO push_tokens (
           token_id, token_hash, account_alias, peer_id, scopes, priority,
           max_uses, used_count, expires_at_ms, revoked_at_ms, label, created_at_ms, last_used_at_ms
         ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, ?, ?, NULL)`,
      )
      .run(
        tokenId,
        tokenHash,
        input.account_alias,
        input.peer_id,
        JSON.stringify(scopes),
        priority,
        maxUses,
        expiresAtMs,
        label,
        nowMs,
      );

    const record = this.getPushTokenById(tokenId, nowMs)!;
    return { token: rawToken, record };
  }

  getPushTokenById(tokenId: string, nowMs = Date.now()): PushTokenPublic | null {
    const row = this.db
      .query<PushTokenRow, [string]>(
        `SELECT token_id, token_hash, account_alias, peer_id, scopes, priority,
                max_uses, used_count, expires_at_ms, revoked_at_ms, label, created_at_ms, last_used_at_ms
         FROM push_tokens WHERE token_id = ?`,
      )
      .get(tokenId.trim());
    return row ? this.hydratePushToken(row, nowMs) : null;
  }

  authenticatePushToken(rawToken: string, nowMs = Date.now()): PushTokenAuthResult {
    const trimmed = rawToken.trim();
    if (!trimmed) {
      return { ok: false, code: "invalid_token", error: "Missing bearer token." };
    }
    const candidateHash = hashPushToken(trimmed);
    const row = this.db
      .query<PushTokenRow, [string]>(
        `SELECT token_id, token_hash, account_alias, peer_id, scopes, priority,
                max_uses, used_count, expires_at_ms, revoked_at_ms, label, created_at_ms, last_used_at_ms
         FROM push_tokens WHERE token_hash = ?`,
      )
      .get(candidateHash);

    // Perform constant-time digest comparison even on miss as defense in depth
    const dummyHash = "0".repeat(64);
    const hashMatches = row ? timingSafeHexEqual(row.token_hash, candidateHash) : timingSafeHexEqual(dummyHash, candidateHash) && false;

    if (!row || !hashMatches) {
      return { ok: false, code: "invalid_token", error: "Invalid push token." };
    }

    const hydrated = this.hydratePushToken(row, nowMs);
    if (hydrated.status === "revoked") {
      return { ok: false, code: "token_revoked", error: `Push token '${hydrated.token_id}' has been revoked.` };
    }
    if (hydrated.status === "expired") {
      return { ok: false, code: "token_expired", error: `Push token '${hydrated.token_id}' has expired.` };
    }
    if (hydrated.status === "exhausted") {
      return {
        ok: false,
        code: "token_exhausted",
        error: `Push token '${hydrated.token_id}' has reached its maximum uses (${hydrated.max_uses}).`,
      };
    }

    return { ok: true, record: hydrated };
  }

  /**
   * Atomically reserve/increment `used_count` for an active push token.
   * Prevents concurrent requests from exceeding `max_uses`.
   */
  claimPushTokenUse(tokenId: string, nowMs = Date.now()): PushTokenPublic | null {
    const res = this.db
      .query(
        `UPDATE push_tokens
         SET used_count = used_count + 1,
             last_used_at_ms = ?
         WHERE token_id = ?
           AND revoked_at_ms IS NULL
           AND expires_at_ms > ?
           AND (max_uses IS NULL OR max_uses <= 0 OR used_count < max_uses)`,
      )
      .run(nowMs, tokenId, nowMs);

    if (res.changes === 0) {
      return null;
    }
    return this.getPushTokenById(tokenId, nowMs);
  }

  /** Refund a previously claimed use slot if delivery failed before sending any item. */
  refundPushTokenUse(tokenId: string): void {
    this.db
      .query(
        `UPDATE push_tokens
         SET used_count = MAX(0, used_count - 1)
         WHERE token_id = ?`,
      )
      .run(tokenId);
  }

  listPushTokens(opts?: { account?: string; includeInactive?: boolean; nowMs?: number }): PushTokenPublic[] {
    const nowMs = opts?.nowMs ?? Date.now();
    const account = opts?.account?.trim();
    const rows = account
      ? this.db
          .query<PushTokenRow, [string]>(
            `SELECT token_id, token_hash, account_alias, peer_id, scopes, priority,
                    max_uses, used_count, expires_at_ms, revoked_at_ms, label, created_at_ms, last_used_at_ms
             FROM push_tokens WHERE account_alias = ? ORDER BY created_at_ms DESC`,
          )
          .all(account)
      : this.db
          .query<PushTokenRow, []>(
            `SELECT token_id, token_hash, account_alias, peer_id, scopes, priority,
                    max_uses, used_count, expires_at_ms, revoked_at_ms, label, created_at_ms, last_used_at_ms
             FROM push_tokens ORDER BY created_at_ms DESC`,
          )
          .all();

    const mapped = rows.map((r) => this.hydratePushToken(r, nowMs));
    return opts?.includeInactive ? mapped : mapped.filter((t) => t.active);
  }

  countActivePushTokens(nowMs = Date.now()): number {
    const row = this.db
      .query<{ c: number }, [number]>(
        `SELECT COUNT(*) AS c FROM push_tokens
         WHERE revoked_at_ms IS NULL
           AND expires_at_ms > ?
           AND (max_uses IS NULL OR max_uses <= 0 OR used_count < max_uses)`,
      )
      .get(nowMs);
    return row?.c ?? 0;
  }

  revokePushToken(tokenId: string, nowMs = Date.now()): PushTokenPublic | null {
    const trimmed = tokenId.trim();
    if (!trimmed) return null;
    const res = this.db
      .query(
        `UPDATE push_tokens
         SET revoked_at_ms = COALESCE(revoked_at_ms, ?)
         WHERE token_id = ?`,
      )
      .run(nowMs, trimmed);
    if (res.changes === 0) return null;
    return this.getPushTokenById(trimmed, nowMs);
  }
}
