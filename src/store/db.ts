import { Database } from "bun:sqlite";
import path from "node:path";
import { ensureStateDirSync } from "./credentials.ts";

export interface PeerRecord {
  peer_id: string;
  latest_context_token: string | null;
  last_inbound_at_ms: number | null;
  last_outbound_at_ms: number | null;
  is_owner: number;
}

export interface PeerPublicStatus {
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
  peer_id: string;
  server_msg_id: string | null;
  created_at_ms: number;
  direction: string;
}

export interface DeliveryLogInput {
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

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS peers (
        peer_id TEXT PRIMARY KEY,
        latest_context_token TEXT,
        last_inbound_at_ms INTEGER,
        last_outbound_at_ms INTEGER,
        is_owner INTEGER NOT NULL DEFAULT 0
      );

      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        server_msg_id TEXT UNIQUE,
        client_id TEXT,
        direction TEXT NOT NULL,
        peer_id TEXT NOT NULL,
        msg_type TEXT NOT NULL,
        text TEXT NOT NULL DEFAULT '',
        quote_msg_id TEXT,
        quote_text TEXT,
        created_at_ms INTEGER NOT NULL,
        raw_json TEXT
      );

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
        agent_name TEXT PRIMARY KEY,
        last_acked_seq INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS delivery_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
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

      CREATE INDEX IF NOT EXISTS idx_delivery_log_created ON delivery_log(created_at_ms);

      CREATE TABLE IF NOT EXISTS kv_state (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
    `);
  }

  close(): void {
    this.db.close();
  }

  // ---- KV State ----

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

  getUpdatesBuf(): string {
    return this.getKv("get_updates_buf") ?? "";
  }

  setUpdatesBuf(buf: string): void {
    if (buf) {
      this.setKv("get_updates_buf", buf);
    }
  }

  getCircuitBreaker(): CircuitBreakerState {
    const raw = this.getKv("circuit_breaker");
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

  setCircuitBreaker(state: CircuitBreakerState): void {
    this.setKv("circuit_breaker", JSON.stringify(state));
  }

  resetCircuitBreaker(): void {
    this.setCircuitBreaker({ tripped: false });
  }

  // ---- Peers ----

  upsertOwnerPeer(peerId: string): void {
    if (!peerId) return;
    this.db
      .query(
        `INSERT INTO peers (peer_id, is_owner) VALUES (?, 1)
         ON CONFLICT(peer_id) DO UPDATE SET is_owner = 1`,
      )
      .run(peerId);
  }

  upsertPeerInbound(peerId: string, contextToken: string | undefined, timestampMs: number): void {
    if (!peerId) return;
    const token = contextToken?.trim() || null;
    this.db
      .query(
        `INSERT INTO peers (peer_id, latest_context_token, last_inbound_at_ms, is_owner)
         VALUES (?, ?, ?, 0)
         ON CONFLICT(peer_id) DO UPDATE SET
           latest_context_token = COALESCE(excluded.latest_context_token, peers.latest_context_token),
           last_inbound_at_ms = CASE
             WHEN peers.last_inbound_at_ms IS NULL OR excluded.last_inbound_at_ms >= peers.last_inbound_at_ms
             THEN excluded.last_inbound_at_ms
             ELSE peers.last_inbound_at_ms
           END`,
      )
      .run(peerId, token, timestampMs);
  }

  markPeerOutbound(peerId: string, timestampMs: number): void {
    if (!peerId) return;
    this.db
      .query(
        `INSERT INTO peers (peer_id, last_outbound_at_ms, is_owner)
         VALUES (?, ?, 0)
         ON CONFLICT(peer_id) DO UPDATE SET last_outbound_at_ms = excluded.last_outbound_at_ms`,
      )
      .run(peerId, timestampMs);
  }

  getPeer(peerId: string): PeerRecord | null {
    return (
      this.db
        .query<PeerRecord, [string]>(
          "SELECT peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner FROM peers WHERE peer_id = ?",
        )
        .get(peerId) ?? null
    );
  }

  listRawPeers(): PeerRecord[] {
    return this.db
      .query<PeerRecord, []>(
        "SELECT peer_id, latest_context_token, last_inbound_at_ms, last_outbound_at_ms, is_owner FROM peers ORDER BY COALESCE(last_inbound_at_ms, 0) DESC, is_owner DESC",
      )
      .all();
  }

  listPublicPeers(activeWindowMs: number, nowMs = Date.now()): PeerPublicStatus[] {
    return this.listRawPeers().map((p) => {
      const hasToken = Boolean(p.latest_context_token);
      const elapsed = p.last_inbound_at_ms != null ? Math.max(0, nowMs - p.last_inbound_at_ms) : Infinity;
      const remainingMs = hasToken && Number.isFinite(elapsed) ? Math.max(0, activeWindowMs - elapsed) : 0;
      return {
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
        .query<{ seq: number }, [string]>("SELECT seq FROM messages WHERE server_msg_id = ?")
        .get(input.server_msg_id);
      if (existing) {
        return { seq: existing.seq, inserted: false };
      }
    }

    const res = this.db
      .query(
        `INSERT INTO messages (server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms, raw_json)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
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

  private hydrateMessages(
    rows: Array<Omit<MessageRecord, "attachments">>,
  ): MessageRecord[] {
    const attMap = this.getAttachmentsForSeqs(rows.map((r) => r.seq));
    return rows.map((r) => ({
      ...r,
      attachments: attMap.get(r.seq) ?? [],
    }));
  }

  getMessageByIdOrSeq(idOrSeq: string): MessageRecord | null {
    const trimmed = idOrSeq.trim();
    if (!trimmed) return null;

    // Try exact server_msg_id match first (handles uint64 strings safely)
    let row = this.db
      .query<Omit<MessageRecord, "attachments">, [string]>(
        `SELECT seq, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms
         FROM messages WHERE server_msg_id = ?`,
      )
      .get(trimmed);

    if (!row && /^\d+$/.test(trimmed)) {
      const seqNum = Number.parseInt(trimmed, 10);
      if (Number.isSafeInteger(seqNum)) {
        row = this.db
          .query<Omit<MessageRecord, "attachments">, [number]>(
            `SELECT seq, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms
             FROM messages WHERE seq = ?`,
          )
          .get(seqNum);
      }
    }

    if (!row) return null;
    return this.hydrateMessages([row])[0] ?? null;
  }

  getMessageTextByServerId(serverMsgId: string): string | null {
    const row = this.db
      .query<{ text: string; msg_type: string }, [string]>(
        "SELECT text, msg_type FROM messages WHERE server_msg_id = ?",
      )
      .get(serverMsgId);
    if (!row) return null;
    return row.text || `[${row.msg_type}]`;
  }

  // ---- Agent Cursors & Inbox ----

  getAgentCursor(agentName: string): number {
    const row = this.db
      .query<{ last_acked_seq: number }, [string]>(
        "SELECT last_acked_seq FROM agent_cursors WHERE agent_name = ?",
      )
      .get(agentName);
    return row?.last_acked_seq ?? 0;
  }

  ackCursor(agentName: string, upToIdOrSeq: string): { agent_name: string; last_acked_seq: number } {
    const msg = this.getMessageByIdOrSeq(upToIdOrSeq);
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
        `INSERT INTO agent_cursors (agent_name, last_acked_seq, updated_at_ms)
         VALUES (?, ?, ?)
         ON CONFLICT(agent_name) DO UPDATE SET
           last_acked_seq = MAX(agent_cursors.last_acked_seq, excluded.last_acked_seq),
           updated_at_ms = excluded.updated_at_ms`,
      )
      .run(agentName, targetSeq, now);

    return {
      agent_name: agentName,
      last_acked_seq: this.getAgentCursor(agentName),
    };
  }

  queryInbox(params: {
    cursor?: string;
    unread?: boolean;
    limit?: number;
    peer?: string;
    sinceMs?: number;
    includeOutbound?: boolean;
  }): { messages: MessageRecord[]; cursor_seq: number | null; latest_seq: number } {
    const conditions: string[] = [];
    const args: Array<string | number> = [];

    if (!params.includeOutbound) {
      conditions.push("direction = 'inbound'");
    }

    let cursorSeq: number | null = null;
    if (params.cursor) {
      cursorSeq = this.getAgentCursor(params.cursor);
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

    // When reading unread with a cursor, return oldest-first so agents process in order;
    // otherwise return newest N messages ordered chronologically (ascending seq).
    let rows: Array<Omit<MessageRecord, "attachments">>;
    if (params.cursor && params.unread) {
      rows = this.db
        .query<Omit<MessageRecord, "attachments">, Array<string | number>>(
          `SELECT seq, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms
           FROM messages ${where} ORDER BY seq ASC LIMIT ?`,
        )
        .all(...args, limit);
    } else {
      rows = this.db
        .query<Omit<MessageRecord, "attachments">, Array<string | number>>(
          `SELECT seq, server_msg_id, client_id, direction, peer_id, msg_type, text, quote_msg_id, quote_text, created_at_ms
           FROM messages ${where} ORDER BY seq DESC LIMIT ?`,
        )
        .all(...args, limit)
        .reverse();
    }

    const maxRow = this.db.query<{ max_seq: number | null }, []>("SELECT MAX(seq) AS max_seq FROM messages").get();
    return {
      messages: this.hydrateMessages(rows),
      cursor_seq: cursorSeq,
      latest_seq: maxRow?.max_seq ?? 0,
    };
  }

  listFiles(params: { limit?: number; peer?: string; sinceMs?: number }): FileEntry[] {
    const conditions: string[] = [];
    const args: Array<string | number> = [];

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

    return this.db
      .query<FileEntry, Array<string | number>>(
        `SELECT a.id, a.msg_seq, a.kind, a.original_name, a.mime_type, a.size_bytes,
                a.local_path, a.sha256, a.status, a.error,
                m.peer_id, m.server_msg_id, m.created_at_ms, m.direction
         FROM attachments a
         JOIN messages m ON m.seq = a.msg_seq
         ${where}
         ORDER BY a.id DESC
         LIMIT ?`,
      )
      .all(...args, limit);
  }

  // ---- Delivery Log & Stats ----

  insertDeliveryLog(entry: DeliveryLogInput): void {
    this.db
      .query(
        `INSERT INTO delivery_log (agent_name, peer_id, item_type, client_id, server_msg_id, file_path, ret, errmsg, delivery_status, created_at_ms)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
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

  getRecentDeliveryTimestamps(windowMs: number, nowMs = Date.now()): number[] {
    const cutoff = nowMs - windowMs;
    const rows = this.db
      .query<{ created_at_ms: number }, [number]>(
        `SELECT created_at_ms FROM delivery_log
         WHERE created_at_ms >= ? AND delivery_status IN ('delivered', 'silent_drop_suspected')
         ORDER BY created_at_ms ASC`,
      )
      .all(cutoff);
    return rows.map((r) => r.created_at_ms);
  }

  getStats(): { messages_count: number; inbound_count: number; outbound_count: number; attachments_count: number } {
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
}
