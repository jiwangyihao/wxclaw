#!/usr/bin/env bun
import fs from "node:fs";
import path from "node:path";
import { loadConfig, WXCLAW_VERSION } from "../config.ts";
import {
  WxclawDaemon,
  type AccountStatusPayload,
  type DaemonStatusPayload,
  type SendResponsePayload,
} from "../daemon/daemon.ts";
import {
  removeAccountAtomic,
  setDefaultAccountAtomic,
} from "../store/credentials.ts";
import {
  WxclawStore,
  type FileEntry,
  type MessageRecord,
  type PushTokenPublic,
  type PushTokenScope,
  type SendPriority,
} from "../store/db.ts";
import { DaemonUnavailableError, ipcRequest, ipcWatchStream } from "./ipc-client.ts";
import { runQrLogin } from "./login.ts";

interface ParsedArgs {
  command: string;
  positionals: string[];
  flags: Record<string, string | boolean | string[]>;
}

const MULTI_VALUE_FLAGS = new Set(["file"]);
const BOOLEAN_FLAGS = new Set([
  "json",
  "jsonl",
  "unread",
  "stdin",
  "wait",
  "no-wait",
  "default",
  "all",
  "help",
  "version",
]);

function parseArgs(argv: string[]): ParsedArgs {
  const command = argv[0] ?? "help";
  const positionals: string[] = [];
  const flags: Record<string, string | boolean | string[]> = {};

  for (let i = 1; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "-h") {
      flags.help = true;
      continue;
    }
    if (arg === "-v") {
      flags.version = true;
      continue;
    }
    if (arg.startsWith("--")) {
      const eqIdx = arg.indexOf("=");
      let key: string;
      let val: string | undefined;
      if (eqIdx !== -1) {
        key = arg.slice(2, eqIdx);
        val = arg.slice(eqIdx + 1);
      } else {
        key = arg.slice(2);
      }

      if (BOOLEAN_FLAGS.has(key) && val === undefined) {
        flags[key] = true;
        continue;
      }

      if (val === undefined) {
        val = argv[i + 1];
        if (val === undefined) {
          throw new Error(`Missing value for --${key}`);
        }
        i += 1;
      }

      if (MULTI_VALUE_FLAGS.has(key)) {
        const arr = Array.isArray(flags[key]) ? (flags[key] as string[]) : [];
        arr.push(val);
        flags[key] = arr;
      } else {
        flags[key] = val;
      }
    } else {
      positionals.push(arg);
    }
  }

  return { command, positionals, flags };
}

function getStringFlag(flags: ParsedArgs["flags"], key: string): string | undefined {
  const v = flags[key];
  return typeof v === "string" ? v : undefined;
}

function getBoolFlag(flags: ParsedArgs["flags"], key: string): boolean {
  return flags[key] === true;
}

function getStringListFlag(flags: ParsedArgs["flags"], key: string): string[] {
  const v = flags[key];
  if (Array.isArray(v)) return v;
  if (typeof v === "string") return [v];
  return [];
}

function parseDurationMs(raw: string): number {
  const trimmed = raw.trim();
  const rel = /^(\d+)(ms|s|m|h|d)$/i.exec(trimmed);
  if (rel) {
    const num = Number.parseInt(rel[1], 10);
    const unit = rel[2].toLowerCase();
    const mult =
      unit === "ms"
        ? 1
        : unit === "s"
          ? 1_000
          : unit === "m"
            ? 60_000
            : unit === "h"
              ? 3_600_000
              : 86_400_000;
    return num * mult;
  }
  if (/^\d+$/.test(trimmed)) {
    return Number.parseInt(trimmed, 10) * 1_000;
  }
  throw new Error(`Invalid duration '${raw}' (use e.g. 60s, 10m, 2h, 1d)`);
}

function parseDurationToSinceMs(raw: string | undefined): number | undefined {
  if (!raw?.trim()) return undefined;
  const trimmed = raw.trim();
  const rel = /^(\d+)(s|m|h|d)$/i.exec(trimmed);
  if (rel) {
    return Date.now() - parseDurationMs(trimmed);
  }
  const parsedDate = Date.parse(trimmed);
  if (Number.isFinite(parsedDate)) return parsedDate;
  throw new Error(`Invalid --since value: ${raw} (use e.g. 30m, 2h, 1d, or ISO timestamp)`);
}

function printJson(data: unknown): void {
  console.log(JSON.stringify(data, null, 2));
}

function printHelp(): void {
  console.log(`wxclaw v${WXCLAW_VERSION} — Shared Multi-Account WeChat ClawBot (iLink 3.0) Daemon & Unified CLI

Usage:
  wxclaw status [--account <alias>] [--json]
  wxclaw accounts [--json]
  wxclaw account default <alias> [--json]
  wxclaw account remove <alias> [--json]
  wxclaw login [--account <alias>] [--default] [--timeout 180] [--json]
  wxclaw inbox [--account <alias>] [--cursor <agent>] [--unread] [--limit N] [--peer <id>] [--since 1h] [--json]
  wxclaw read <id_or_seq> [--account <alias>] [--json]
  wxclaw files [--account <alias>] [--limit N] [--peer <id>] [--since 24h] [--json]
  wxclaw ack [--account <alias>] --cursor <agent> --up-to <id_or_seq> [--json]
  wxclaw watch [--account <alias>] [--cursor <agent>] [--json|--jsonl]
  wxclaw send [--account <alias>] [--to <peer_id>] [--text "..."] [--stdin] [--file /abs/path]... [--agent <name>] [--priority normal|urgent] [--wait|--no-wait] [--json]
  wxclaw token create [--account <alias>] [--to <peer_id>] [--ttl 10m] [--max-uses 5] [--priority normal|urgent] [--scope send_text,send_file] [--label <name>] [--json]
  wxclaw token list [--account <alias>] [--all] [--json]
  wxclaw token revoke <token_id> [--json]
  wxclaw circuit-reset [--account <alias>] [--all] [--json]
  wxclaw daemon
`);
}

function formatMessageHuman(m: MessageRecord): string {
  const ts = new Date(m.created_at_ms).toISOString();
  const lines = [
    `#${m.seq} [${ts}] [${m.account}] (${m.direction}) peer=${m.peer_id} type=${m.msg_type}${m.server_msg_id ? ` id=${m.server_msg_id}` : ""}`,
  ];
  if (m.quote_text) {
    lines.push(`  > quote: ${m.quote_text}`);
  } else if (m.quote_msg_id) {
    lines.push(`  > quote: [msg_id=${m.quote_msg_id}]`);
  }
  if (m.text) {
    lines.push(`  ${m.text}`);
  }
  for (const att of m.attachments) {
    lines.push(
      `  [attachment:${att.kind}] ${att.original_name} (${att.size_bytes}B, ${att.mime_type}, status=${att.status}) -> ${att.local_path || att.error || "(none)"}`,
    );
  }
  return lines.join("\n");
}

function formatAccountHuman(a: AccountStatusPayload): string {
  const defTag = a.is_default ? " [default]" : "";
  const cb = a.circuit_breaker.tripped ? `TRIPPED (${a.circuit_breaker.reason})` : "closed";
  const rl = a.rate_limit;
  const reserveNote =
    rl.urgent_reserve > 0
      ? ` (normal_rem=${rl.normal_remaining}, urgent_rem=${rl.urgent_remaining}, reserve=${rl.urgent_reserve})`
      : "";
  const lines = [
    `- ${a.alias}${defTag}: state=${a.state} bot=${a.ilink_bot_id} owner=${a.owner_user_id || "-"}`,
    `    rate_limit=${rl.used}/${rl.limit} (${rl.window_sec}s)${reserveNote} circuit=${cb} msgs=${a.stats.messages_count} (in=${a.stats.inbound_count}, out=${a.stats.outbound_count}, files=${a.stats.attachments_count})`,
  ];
  for (const p of a.peers) {
    lines.push(
      `    peer ${p.peer_id}: window_active=${p.window_active} remaining=${p.window_remaining_sec}s has_context_token=${p.has_context_token}`,
    );
  }
  return lines.join("\n");
}

async function readStdinAll(): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString("utf-8").trim();
}

async function cmdDaemon(): Promise<void> {
  const config = loadConfig();
  const daemon = new WxclawDaemon(config);
  await daemon.start();

  let shuttingDown = false;
  const shutdown = async (sig: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[${new Date().toISOString()}] [INFO] Received ${sig}, shutting down wxclaw daemon...`);
    await daemon.stop();
    process.exit(0);
  };

  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT", () => void shutdown("SIGINT"));
}

async function cmdStatus(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const qs = account ? `?account=${encodeURIComponent(account)}` : "";

  try {
    const res = await ipcRequest<DaemonStatusPayload & { error?: string }>({
      socketPath: config.socketPath,
      method: "GET",
      path: `/v1/status${qs}`,
      timeoutMs: 5_000,
    });
    if (asJson) {
      printJson(res.data);
      if (res.status >= 400) process.exit(1);
      return;
    }
    if (res.status >= 400) {
      console.error(res.data.error ?? "Failed to fetch status");
      process.exit(1);
    }
    const s = res.data;
    console.log(`wxclaw daemon: ${s.state} (pid=${s.pid}, uptime=${s.uptime_sec}s, accounts=${s.accounts_count}, default=${s.default_account ?? "-"})`);
    if (s.push_http) {
      const epStr = s.push_http.enabled ? s.push_http.endpoints.join(", ") : "disabled";
      console.log(`fast-push http: ${epStr} (active_tokens=${s.push_http.active_tokens_count})`);
    }
    console.log(`total messages: ${s.stats.messages_count} (in=${s.stats.inbound_count}, out=${s.stats.outbound_count}), attachments=${s.stats.attachments_count}`);
    if (s.accounts.length === 0) {
      console.log("bound accounts: none (run 'wxclaw login --account main')");
    } else {
      console.log("accounts:");
      for (const a of s.accounts) {
        console.log(formatAccountHuman(a));
      }
    }
  } catch (err) {
    const payload = {
      ok: false,
      state: "stopped",
      error_code: "daemon_unreachable",
      error: err instanceof Error ? err.message : String(err),
    };
    if (asJson) {
      printJson(payload);
    } else {
      console.error(payload.error);
    }
    process.exit(1);
  }
}

async function cmdAccounts(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const res = await ipcRequest<{ ok: boolean; default_account: string | null; accounts: AccountStatusPayload[] }>({
    socketPath: config.socketPath,
    method: "GET",
    path: "/v1/accounts",
    timeoutMs: 5_000,
  });

  if (asJson) {
    printJson(res.data);
    return;
  }
  if (res.data.accounts.length === 0) {
    console.log("(no bound accounts — run 'wxclaw login --account main')");
    return;
  }
  for (const a of res.data.accounts) {
    console.log(formatAccountHuman(a));
  }
}

async function cmdAccountManage(positionals: string[], flags: ParsedArgs["flags"]): Promise<void> {
  const sub = positionals[0];
  const alias = positionals[1];
  const asJson = getBoolFlag(flags, "json");
  const config = loadConfig();

  if (sub === "default") {
    if (!alias) throw new Error("Usage: wxclaw account default <alias> [--json]");
    let data: unknown;
    let status = 200;
    try {
      const res = await ipcRequest({
        socketPath: config.socketPath,
        method: "POST",
        path: "/v1/accounts/default",
        body: { alias },
        timeoutMs: 5_000,
      });
      status = res.status;
      data = res.data;
    } catch (err) {
      if (err instanceof DaemonUnavailableError) {
        const updated = await setDefaultAccountAtomic({
          accountsPath: config.accountsPath,
          legacyCredentialsPath: config.credentialsPath,
          alias,
        });
        data = { ok: true, default_account: updated.find((a) => a.is_default)?.alias ?? null };
      } else {
        throw err;
      }
    }

    if (asJson) {
      printJson(data);
    } else if (status < 400) {
      console.log(`Default account set to '${alias}'.`);
    } else {
      console.error((data as { error?: string })?.error ?? "Failed to set default account");
    }
    if (status >= 400) process.exit(1);
    return;
  }

  if (sub === "remove" || sub === "rm" || sub === "delete") {
    if (!alias) throw new Error("Usage: wxclaw account remove <alias> [--json]");
    let data: unknown;
    let status = 200;
    try {
      const res = await ipcRequest({
        socketPath: config.socketPath,
        method: "POST",
        path: "/v1/accounts/remove",
        body: { alias },
        timeoutMs: 10_000,
      });
      status = res.status;
      data = res.data;
    } catch (err) {
      if (err instanceof DaemonUnavailableError) {
        const res = await removeAccountAtomic({
          accountsPath: config.accountsPath,
          legacyCredentialsPath: config.credentialsPath,
          alias,
        });
        data = {
          ok: true,
          removed: res.removed.alias,
          default_account: res.remaining.find((a) => a.is_default)?.alias ?? null,
        };
      } else {
        throw err;
      }
    }

    if (asJson) {
      printJson(data);
    } else if (status < 400) {
      console.log(`Account '${alias}' removed (poller stopped; historical messages preserved in SQLite).`);
    } else {
      console.error((data as { error?: string })?.error ?? "Failed to remove account");
    }
    if (status >= 400) process.exit(1);
    return;
  }

  throw new Error("Usage: wxclaw account <default|remove> <alias> [--json]");
}

async function cmdLogin(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const setDefault = getBoolFlag(flags, "default");
  const timeoutRaw = getStringFlag(flags, "timeout");
  const timeoutSec = timeoutRaw ? Number.parseInt(timeoutRaw, 10) : 180;

  const result = await runQrLogin({
    config,
    account,
    setDefault,
    timeoutSec,
    json: asJson,
  });

  if (asJson) {
    printJson(result);
  } else if (result.ok) {
    console.log(
      `Login succeeded (${result.status})! account=${result.account ?? "-"}${result.is_default ? " [default]" : ""} bot=${result.ilink_bot_id ?? "-"} user=${result.ilink_user_id ?? "-"} daemon_reloaded=${result.daemon_reloaded}`,
    );
  } else {
    console.error(`Login failed (${result.status}): ${result.error ?? "unknown error"}`);
  }
  if (!result.ok) process.exit(1);
}

async function cmdInbox(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const cursor = getStringFlag(flags, "cursor");
  const unread = getBoolFlag(flags, "unread");
  const limitRaw = getStringFlag(flags, "limit");
  const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
  const peer = getStringFlag(flags, "peer");
  const sinceMs = parseDurationToSinceMs(getStringFlag(flags, "since"));

  let data: {
    ok: boolean;
    account: string | null;
    messages: MessageRecord[];
    cursor_seq: number | null;
    latest_seq: number;
  };
  try {
    const qs = new URLSearchParams();
    if (account) qs.set("account", account);
    if (cursor) qs.set("cursor", cursor);
    if (unread) qs.set("unread", "1");
    qs.set("limit", String(limit));
    if (peer) qs.set("peer", peer);
    if (sinceMs != null) qs.set("since_ms", String(sinceMs));
    const res = await ipcRequest<typeof data>({
      socketPath: config.socketPath,
      method: "GET",
      path: `/v1/inbox?${qs.toString()}`,
      timeoutMs: 5_000,
    });
    data = res.data;
  } catch (err) {
    if (err instanceof DaemonUnavailableError && fs.existsSync(config.dbPath)) {
      const store = new WxclawStore(config.dbPath, { readonly: true });
      try {
        data = { ok: true, ...store.queryInbox({ account, cursor, unread, limit, peer, sinceMs }) };
      } finally {
        store.close();
      }
    } else {
      throw err;
    }
  }

  if (asJson) {
    printJson(data);
    return;
  }
  if (data.messages.length === 0) {
    console.log("(no messages)");
    return;
  }
  for (const m of data.messages) {
    console.log(formatMessageHuman(m));
  }
}

async function cmdRead(positionals: string[], flags: ParsedArgs["flags"]): Promise<void> {
  const id = positionals[0];
  if (!id) throw new Error("Usage: wxclaw read <id_or_seq> [--account <alias>] [--json]");
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const qs = account ? `?account=${encodeURIComponent(account)}` : "";

  let result: { ok: boolean; message?: MessageRecord; error?: string };
  let status = 200;
  try {
    const res = await ipcRequest<typeof result>({
      socketPath: config.socketPath,
      method: "GET",
      path: `/v1/read/${encodeURIComponent(id)}${qs}`,
      timeoutMs: 5_000,
    });
    status = res.status;
    result = res.data;
  } catch (err) {
    if (err instanceof DaemonUnavailableError && fs.existsSync(config.dbPath)) {
      const store = new WxclawStore(config.dbPath, { readonly: true });
      try {
        const msg = store.getMessageByIdOrSeq(id, account);
        if (!msg) {
          status = 404;
          result = { ok: false, error: `Message not found: ${id}` };
        } else {
          result = { ok: true, message: msg };
        }
      } finally {
        store.close();
      }
    } else {
      throw err;
    }
  }

  if (asJson) {
    printJson(result);
  } else if (result.ok && result.message) {
    console.log(formatMessageHuman(result.message));
  } else {
    console.error(result.error ?? "Not found");
  }
  if (status >= 400 || !result.ok) process.exit(1);
}

async function cmdFiles(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const limitRaw = getStringFlag(flags, "limit");
  const limit = limitRaw ? Number.parseInt(limitRaw, 10) : 50;
  const peer = getStringFlag(flags, "peer");
  const sinceMs = parseDurationToSinceMs(getStringFlag(flags, "since"));

  let data: { ok: boolean; account?: string | null; files: FileEntry[] };
  try {
    const qs = new URLSearchParams({ limit: String(limit) });
    if (account) qs.set("account", account);
    if (peer) qs.set("peer", peer);
    if (sinceMs != null) qs.set("since_ms", String(sinceMs));
    const res = await ipcRequest<typeof data>({
      socketPath: config.socketPath,
      method: "GET",
      path: `/v1/files?${qs.toString()}`,
      timeoutMs: 5_000,
    });
    data = res.data;
  } catch (err) {
    if (err instanceof DaemonUnavailableError && fs.existsSync(config.dbPath)) {
      const store = new WxclawStore(config.dbPath, { readonly: true });
      try {
        data = { ok: true, account: account ?? null, files: store.listFiles({ account, limit, peer, sinceMs }) };
      } finally {
        store.close();
      }
    } else {
      throw err;
    }
  }

  if (asJson) {
    printJson(data);
    return;
  }
  if (data.files.length === 0) {
    console.log("(no files)");
    return;
  }
  for (const f of data.files) {
    console.log(
      `#${f.msg_seq} [${f.account}] [${f.kind}] ${f.original_name} (${f.size_bytes}B, ${f.mime_type}) -> ${f.local_path}`,
    );
  }
}

async function cmdAck(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const cursor = getStringFlag(flags, "cursor");
  const upTo = getStringFlag(flags, "up-to");
  if (!cursor || !upTo) {
    throw new Error("Usage: wxclaw ack [--account <alias>] --cursor <agent> --up-to <id_or_seq> [--json]");
  }

  const res = await ipcRequest<{
    ok: boolean;
    agent_name?: string;
    account?: string | null;
    last_acked_seq?: number;
    error?: string;
  }>({
    socketPath: config.socketPath,
    method: "POST",
    path: "/v1/ack",
    body: { ...(account ? { account } : {}), cursor, up_to: upTo },
    timeoutMs: 5_000,
  });

  if (asJson) {
    printJson(res.data);
  } else if (res.data.ok) {
    const scopeNote = res.data.account ? ` (account=${res.data.account})` : " (all accounts)";
    console.log(`Cursor '${res.data.agent_name}'${scopeNote} advanced to seq=${res.data.last_acked_seq}`);
  } else {
    console.error(res.data.error ?? "ack failed");
  }
  if (res.status >= 400 || !res.data.ok) process.exit(1);
}

async function cmdWatch(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const account = getStringFlag(flags, "account");
  const cursor = getStringFlag(flags, "cursor");
  const jsonl = getBoolFlag(flags, "jsonl") || getBoolFlag(flags, "json");
  const ac = new AbortController();

  process.on("SIGINT", () => ac.abort());
  process.on("SIGTERM", () => ac.abort());

  await ipcWatchStream({
    socketPath: config.socketPath,
    account,
    cursor,
    signal: ac.signal,
    onLine: (line) => {
      if (jsonl) {
        console.log(line);
      } else {
        try {
          const msg = JSON.parse(line) as MessageRecord;
          console.log(formatMessageHuman(msg));
        } catch {
          console.log(line);
        }
      }
    },
  });
}

async function cmdSend(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const to = getStringFlag(flags, "to");
  let text = getStringFlag(flags, "text");
  if (getBoolFlag(flags, "stdin")) {
    const stdinText = await readStdinAll();
    text = text ? `${text}\n${stdinText}` : stdinText;
  }
  const files = getStringListFlag(flags, "file").map((f) => path.resolve(f));
  const agent = getStringFlag(flags, "agent") ?? process.env.WXCLAW_AGENT ?? "cli";
  const wait = getBoolFlag(flags, "wait");
  const noWait = getBoolFlag(flags, "no-wait");
  const priorityRaw = getStringFlag(flags, "priority")?.trim().toLowerCase();
  let priority: SendPriority | undefined;
  if (priorityRaw !== undefined) {
    if (priorityRaw !== "normal" && priorityRaw !== "urgent") {
      throw new Error(`Invalid --priority '${priorityRaw}'. Use 'normal' or 'urgent'.`);
    }
    priority = priorityRaw;
  }

  if (!text && files.length === 0) {
    throw new Error("Provide --text, --stdin, and/or --file <path>");
  }

  const res = await ipcRequest<SendResponsePayload>({
    socketPath: config.socketPath,
    method: "POST",
    path: "/v1/send",
    body: {
      ...(account ? { account } : {}),
      ...(to ? { to } : {}),
      ...(text ? { text } : {}),
      ...(files.length > 0 ? { files } : {}),
      ...(priority ? { priority } : {}),
      agent,
      wait,
      no_wait: noWait,
    },
    timeoutMs: wait ? 360_000 : 120_000,
  });

  if (asJson) {
    printJson(res.data);
  } else if (res.data.ok) {
    console.log(
      `Sent ${res.data.items_sent?.length ?? 0} item(s) via [${res.data.account ?? "-"}] to ${res.data.peer_id} (last message_id=${res.data.server_message_id ?? "-"}, window_remaining=${res.data.window_remaining_sec ?? 0}s)`,
    );
  } else {
    console.error(`Send failed [${res.data.error_code ?? "error"}]: ${res.data.error ?? "unknown error"}`);
  }

  if (res.status >= 400 || !res.data.ok) process.exit(1);
}

async function cmdToken(positionals: string[], flags: ParsedArgs["flags"]): Promise<void> {
  const sub = positionals[0];
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");

  if (sub === "create") {
    const account = getStringFlag(flags, "account");
    const to = getStringFlag(flags, "to");
    const ttlRaw = getStringFlag(flags, "ttl");
    const ttlMs = ttlRaw ? parseDurationMs(ttlRaw) : undefined;
    const maxUsesRaw = getStringFlag(flags, "max-uses");
    let maxUses: number | null | undefined;
    if (maxUsesRaw !== undefined) {
      const parsed = Number.parseInt(maxUsesRaw, 10);
      if (!Number.isFinite(parsed) || parsed < 0) {
        throw new Error(`Invalid --max-uses '${maxUsesRaw}'. Use a non-negative integer (0 = unlimited).`);
      }
      maxUses = parsed === 0 ? null : parsed;
    }

    const priorityRaw = getStringFlag(flags, "priority")?.trim().toLowerCase();
    let priority: SendPriority | undefined;
    if (priorityRaw !== undefined) {
      if (priorityRaw !== "normal" && priorityRaw !== "urgent") {
        throw new Error(`Invalid --priority '${priorityRaw}'. Use 'normal' or 'urgent'.`);
      }
      priority = priorityRaw;
    }

    const scopeRaw = getStringFlag(flags, "scope") ?? getStringFlag(flags, "scopes");
    let scopes: PushTokenScope[] | undefined;
    if (scopeRaw !== undefined) {
      scopes = [];
      for (const part of scopeRaw.split(",")) {
        const s = part.trim();
        if (!s) continue;
        if (s !== "send_text" && s !== "send_file") {
          throw new Error(`Invalid --scope value '${s}'. Allowed: send_text, send_file.`);
        }
        if (!scopes.includes(s)) scopes.push(s);
      }
      if (scopes.length === 0) {
        throw new Error("Provide at least one valid scope (send_text, send_file).");
      }
    }

    const label = getStringFlag(flags, "label");

    const res = await ipcRequest<{
      ok: boolean;
      error?: string;
      token_id?: string;
      token?: string;
      account?: string;
      peer_id?: string;
      scopes?: PushTokenScope[];
      priority?: SendPriority;
      max_uses?: number | null;
      uses_remaining?: number | null;
      expires_at?: string;
      label?: string;
      push_url?: string | null;
      tailscale_push_url?: string | null;
      push_urls?: string[];
      curl_example?: string;
    }>({
      socketPath: config.socketPath,
      method: "POST",
      path: "/v1/tokens",
      body: {
        ...(account ? { account } : {}),
        ...(to ? { to } : {}),
        ...(ttlMs !== undefined ? { ttl_ms: ttlMs } : {}),
        ...(maxUses !== undefined ? { max_uses: maxUses } : {}),
        ...(priority ? { priority } : {}),
        ...(scopes ? { scopes } : {}),
        ...(label ? { label } : {}),
      },
      timeoutMs: 5_000,
    });

    if (asJson) {
      printJson(res.data);
    } else if (res.data.ok) {
      console.log(`Created push token ${res.data.token_id} (shown ONCE — store or inject securely):`);
      console.log(`  token:      ${res.data.token}`);
      console.log(`  account:    ${res.data.account} -> peer=${res.data.peer_id}`);
      console.log(
        `  policy:     priority=${res.data.priority} scopes=${(res.data.scopes ?? []).join(",")} max_uses=${res.data.max_uses ?? "unlimited"} expires=${res.data.expires_at}`,
      );
      if (res.data.label) console.log(`  label:      ${res.data.label}`);
      if (res.data.push_url) console.log(`  push_url:   ${res.data.push_url}`);
      if (res.data.tailscale_push_url) console.log(`  tailscale:  ${res.data.tailscale_push_url}`);
      if (res.data.curl_example) console.log(`  example:\n    ${res.data.curl_example}`);
    } else {
      console.error(res.data.error ?? "Failed to create token");
    }
    if (res.status >= 400 || !res.data.ok) process.exit(1);
    return;
  }

  if (sub === "list" || sub === "ls") {
    const account = getStringFlag(flags, "account");
    const includeInactive = getBoolFlag(flags, "all");
    let data: { ok: boolean; account?: string | null; tokens: PushTokenPublic[] };
    try {
      const qs = new URLSearchParams();
      if (account) qs.set("account", account);
      if (includeInactive) qs.set("all", "1");
      const queryStr = qs.toString() ? `?${qs.toString()}` : "";
      const res = await ipcRequest<typeof data>({
        socketPath: config.socketPath,
        method: "GET",
        path: `/v1/tokens${queryStr}`,
        timeoutMs: 5_000,
      });
      data = res.data;
    } catch (err) {
      if (err instanceof DaemonUnavailableError && fs.existsSync(config.dbPath)) {
        const store = new WxclawStore(config.dbPath, { readonly: true });
        try {
          data = {
            ok: true,
            account: account ?? null,
            tokens: store.listPushTokens({ account, includeInactive }),
          };
        } finally {
          store.close();
        }
      } else {
        throw err;
      }
    }

    if (asJson) {
      printJson(data);
      return;
    }
    if (data.tokens.length === 0) {
      console.log(includeInactive ? "(no push tokens)" : "(no active push tokens; pass --all to show expired/revoked)");
      return;
    }
    for (const t of data.tokens) {
      const usesStr = t.max_uses != null ? `${t.used_count}/${t.max_uses}` : `${t.used_count}/inf`;
      const labelStr = t.label ? ` label=${t.label}` : "";
      console.log(
        `${t.token_id} [${t.status}] account=${t.account} peer=${t.peer_id} priority=${t.priority} scopes=${t.scopes.join(",")} uses=${usesStr} expires=${t.expires_at}${labelStr}`,
      );
    }
    return;
  }

  if (sub === "revoke" || sub === "rm" || sub === "delete") {
    const tokenId = positionals[1];
    if (!tokenId) {
      throw new Error("Usage: wxclaw token revoke <token_id> [--json]");
    }
    const res = await ipcRequest<{ ok: boolean; token?: PushTokenPublic; error?: string }>({
      socketPath: config.socketPath,
      method: "POST",
      path: "/v1/tokens/revoke",
      body: { token_id: tokenId },
      timeoutMs: 5_000,
    });
    if (asJson) {
      printJson(res.data);
    } else if (res.data.ok && res.data.token) {
      console.log(`Revoked push token ${res.data.token.token_id} (account=${res.data.token.account}).`);
    } else {
      console.error(res.data.error ?? "Failed to revoke token");
    }
    if (res.status >= 400 || !res.data.ok) process.exit(1);
    return;
  }

  throw new Error("Usage: wxclaw token <create|list|revoke> [options]");
}

async function cmdCircuitReset(flags: ParsedArgs["flags"]): Promise<void> {
  const config = loadConfig();
  const asJson = getBoolFlag(flags, "json");
  const account = getStringFlag(flags, "account");
  const all = getBoolFlag(flags, "all");

  const res = await ipcRequest<{
    ok: boolean;
    account?: string;
    reset_accounts?: string[];
    state?: string;
    error?: string;
  }>({
    socketPath: config.socketPath,
    method: "POST",
    path: "/v1/circuit-reset",
    body: { ...(account ? { account } : {}), ...(all ? { all: true } : {}) },
    timeoutMs: 5_000,
  });

  if (asJson) {
    printJson(res.data);
  } else if (res.data.ok) {
    const targets = res.data.reset_accounts?.join(", ") || res.data.account || "-";
    console.log(`Circuit breaker reset for [${targets}]. State: ${res.data.state}`);
  } else {
    console.error(res.data.error ?? "circuit-reset failed");
  }
  if (res.status >= 400 || !res.data.ok) process.exit(1);
}

async function main(): Promise<void> {
  const parsed = parseArgs(process.argv.slice(2));
  if (parsed.flags.version || parsed.command === "--version" || parsed.command === "-v") {
    console.log(WXCLAW_VERSION);
    return;
  }
  if (parsed.flags.help || parsed.command === "help" || parsed.command === "--help" || parsed.command === "-h") {
    printHelp();
    return;
  }

  switch (parsed.command) {
    case "daemon":
      await cmdDaemon();
      break;
    case "status":
      await cmdStatus(parsed.flags);
      break;
    case "accounts":
      await cmdAccounts(parsed.flags);
      break;
    case "account":
      await cmdAccountManage(parsed.positionals, parsed.flags);
      break;
    case "login":
      await cmdLogin(parsed.flags);
      break;
    case "inbox":
      await cmdInbox(parsed.flags);
      break;
    case "read":
      await cmdRead(parsed.positionals, parsed.flags);
      break;
    case "files":
      await cmdFiles(parsed.flags);
      break;
    case "ack":
      await cmdAck(parsed.flags);
      break;
    case "watch":
      await cmdWatch(parsed.flags);
      break;
    case "send":
      await cmdSend(parsed.flags);
      break;
    case "token":
      await cmdToken(parsed.positionals, parsed.flags);
      break;
    case "circuit-reset":
      await cmdCircuitReset(parsed.flags);
      break;
    default:
      throw new Error(`Unknown command: ${parsed.command}. Run 'wxclaw --help'.`);
  }
}

main().catch((err) => {
  const asJson = process.argv.includes("--json");
  const message = err instanceof Error ? err.message : String(err);
  if (asJson) {
    printJson({ ok: false, error: message });
  } else {
    console.error(`Error: ${message}`);
  }
  process.exit(1);
});
