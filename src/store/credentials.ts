import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import type { AccountCredentials, AccountsStoreFile, Credentials } from "../protocol/types.ts";

export function ensureStateDirSync(stateDir: string): void {
  fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  try {
    fs.chmodSync(stateDir, 0o700);
  } catch {
    // Ignore chmod error on non-POSIX filesystems
  }
}

export async function ensureStateDir(stateDir: string): Promise<void> {
  await fsp.mkdir(stateDir, { recursive: true, mode: 0o700 });
  try {
    await fsp.chmod(stateDir, 0o700);
  } catch {
    // Ignore chmod error on non-POSIX filesystems
  }
}

export function sanitizeAlias(raw: string): string {
  const cleaned = raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
  if (!cleaned || cleaned === "." || cleaned === "..") {
    throw new Error(`Invalid account alias: "${raw}". Use letters, numbers, '.', '_' or '-'.`);
  }
  return cleaned;
}

export function deriveAutoAlias(ilinkBotId: string, existingAliases: Set<string>): string {
  if (existingAliases.size === 0 && !existingAliases.has("main")) {
    return "main";
  }
  const stemRaw = ilinkBotId.split("@")[0] ?? "bot";
  let base = stemRaw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 36);
  if (!base || base === "." || base === "..") {
    base = "bot";
  }
  if (!existingAliases.has(base)) return base;
  let n = 2;
  while (existingAliases.has(`${base}-${n}`)) {
    n += 1;
  }
  return `${base}-${n}`;
}

export function loadLegacyCredentialsSync(credentialsPath: string): Credentials | null {
  try {
    if (!fs.existsSync(credentialsPath)) return null;
    const raw = fs.readFileSync(credentialsPath, "utf-8");
    const parsed = JSON.parse(raw) as Partial<Credentials>;
    if (!parsed.bot_token || !parsed.ilink_bot_id || !parsed.baseurl) {
      return null;
    }
    return {
      bot_token: parsed.bot_token,
      ilink_bot_id: parsed.ilink_bot_id,
      baseurl: parsed.baseurl,
      ilink_user_id: parsed.ilink_user_id ?? "",
      saved_at_ms: parsed.saved_at_ms ?? Date.now(),
      local_token_history: Array.isArray(parsed.local_token_history)
        ? parsed.local_token_history.filter((t): t is string => typeof t === "string" && t.length > 0)
        : [parsed.bot_token],
    };
  } catch {
    return null;
  }
}

function normalizeDefaultFlag(accounts: AccountCredentials[]): AccountCredentials[] {
  if (accounts.length === 0) return accounts;
  let foundDefault = false;
  const normalized = accounts.map((acc) => {
    if (acc.is_default && !foundDefault) {
      foundDefault = true;
      return { ...acc, is_default: true };
    }
    return { ...acc, is_default: false };
  });
  if (!foundDefault) {
    normalized[0] = { ...normalized[0], is_default: true };
  }
  return normalized;
}

function writeAccountsFileSyncAtomic(accountsPath: string, accounts: AccountCredentials[]): void {
  ensureStateDirSync(path.dirname(accountsPath));
  const payload: AccountsStoreFile = {
    version: 2,
    accounts: normalizeDefaultFlag(accounts),
  };
  const tmpPath = `${accountsPath}.tmp.${process.pid}.${Date.now()}`;
  fs.writeFileSync(tmpPath, `${JSON.stringify(payload, null, 2)}\n`, { mode: 0o600, encoding: "utf-8" });
  try {
    fs.chmodSync(tmpPath, 0o600);
  } catch {
    // Ignore
  }
  fs.renameSync(tmpPath, accountsPath);
  try {
    fs.chmodSync(accountsPath, 0o600);
  } catch {
    // Ignore
  }
}

export async function writeAccountsFileAtomic(
  accountsPath: string,
  accounts: AccountCredentials[],
): Promise<AccountCredentials[]> {
  await ensureStateDir(path.dirname(accountsPath));
  const normalized = normalizeDefaultFlag(accounts);
  const payload: AccountsStoreFile = {
    version: 2,
    accounts: normalized,
  };
  const tmpPath = `${accountsPath}.tmp.${process.pid}.${Date.now()}`;
  await fsp.writeFile(tmpPath, `${JSON.stringify(payload, null, 2)}\n`, {
    mode: 0o600,
    encoding: "utf-8",
  });
  try {
    await fsp.chmod(tmpPath, 0o600);
  } catch {
    // Ignore
  }
  await fsp.rename(tmpPath, accountsPath);
  try {
    await fsp.chmod(accountsPath, 0o600);
  } catch {
    // Ignore
  }
  return normalized;
}

/**
 * Load all bound accounts from accounts.json (0600).
 * Auto-migrates legacy single-account credentials.json if accounts.json does not exist yet.
 */
export function loadAccountsSync(
  accountsPath: string,
  legacyCredentialsPath?: string,
): AccountCredentials[] {
  if (fs.existsSync(accountsPath)) {
    try {
      const raw = fs.readFileSync(accountsPath, "utf-8");
      const parsed = JSON.parse(raw) as Partial<AccountsStoreFile>;
      if (Array.isArray(parsed.accounts)) {
        const valid = parsed.accounts.filter(
          (a): a is AccountCredentials =>
            Boolean(a && a.alias && a.bot_token && a.ilink_bot_id && a.baseurl),
        );
        return normalizeDefaultFlag(valid);
      }
    } catch {
      return [];
    }
  }

  // Auto-migrate legacy single credentials.json if present
  if (legacyCredentialsPath && fs.existsSync(legacyCredentialsPath)) {
    const legacy = loadLegacyCredentialsSync(legacyCredentialsPath);
    if (legacy) {
      const migrated: AccountCredentials[] = [
        {
          ...legacy,
          alias: "main",
          is_default: true,
        },
      ];
      try {
        writeAccountsFileSyncAtomic(accountsPath, migrated);
      } catch {
        // Return migrated in-memory even if readonly
      }
      return migrated;
    }
  }

  return [];
}

export function getAllLocalTokenListSync(
  accountsPath: string,
  legacyCredentialsPath?: string,
  preferredAlias?: string,
): string[] {
  const accounts = loadAccountsSync(accountsPath, legacyCredentialsPath);
  const ordered = preferredAlias
    ? [
        ...accounts.filter((a) => a.alias === preferredAlias),
        ...accounts.filter((a) => a.alias !== preferredAlias),
      ]
    : accounts;

  const deduped: string[] = [];
  for (const acc of ordered) {
    const list = [acc.bot_token, ...(acc.local_token_history ?? [])];
    for (const tok of list) {
      if (tok && !deduped.includes(tok)) {
        deduped.push(tok);
        if (deduped.length >= 10) return deduped;
      }
    }
  }
  return deduped;
}

/**
 * Upsert one account into accounts.json (0600) without clobbering other bound accounts.
 * Deduplicates by alias and by ilink_bot_id (so two pollers never poll the exact same bot).
 */
export async function upsertAccountAtomic(params: {
  accountsPath: string;
  legacyCredentialsPath?: string;
  alias?: string;
  setDefault?: boolean;
  creds: Omit<Credentials, "saved_at_ms" | "local_token_history">;
}): Promise<AccountCredentials> {
  const existing = loadAccountsSync(params.accountsPath, params.legacyCredentialsPath);
  const existingAliases = new Set(existing.map((a) => a.alias));

  let resolvedAlias: string;
  if (params.alias?.trim()) {
    resolvedAlias = sanitizeAlias(params.alias);
  } else {
    const sameBot = existing.find((a) => a.ilink_bot_id === params.creds.ilink_bot_id);
    resolvedAlias = sameBot
      ? sameBot.alias
      : deriveAutoAlias(params.creds.ilink_bot_id, existingAliases);
  }

  const prevSameAlias = existing.find((a) => a.alias === resolvedAlias);
  const prevSameBot = existing.find((a) => a.ilink_bot_id === params.creds.ilink_bot_id);
  const prevHistory = [
    ...(prevSameAlias?.local_token_history ?? []),
    ...(prevSameAlias?.bot_token ? [prevSameAlias.bot_token] : []),
    ...(prevSameBot?.local_token_history ?? []),
    ...(prevSameBot?.bot_token ? [prevSameBot.bot_token] : []),
  ];
  const history = [
    params.creds.bot_token,
    ...prevHistory.filter((t) => t && t !== params.creds.bot_token),
  ].slice(0, 10);

  // Remove any previous entry with the same alias or same ilink_bot_id
  const others = existing.filter(
    (a) => a.alias !== resolvedAlias && a.ilink_bot_id !== params.creds.ilink_bot_id,
  );

  const shouldBeDefault =
    Boolean(params.setDefault) ||
    others.length === 0 ||
    Boolean(prevSameAlias?.is_default) ||
    Boolean(prevSameBot?.is_default);

  const updatedOthers = shouldBeDefault
    ? others.map((a) => ({ ...a, is_default: false }))
    : others;

  const entry: AccountCredentials = {
    alias: resolvedAlias,
    bot_token: params.creds.bot_token,
    ilink_bot_id: params.creds.ilink_bot_id,
    baseurl: params.creds.baseurl,
    ilink_user_id: params.creds.ilink_user_id,
    is_default: shouldBeDefault,
    saved_at_ms: Date.now(),
    local_token_history: history,
  };

  const savedAll = await writeAccountsFileAtomic(params.accountsPath, [...updatedOthers, entry]);
  return savedAll.find((a) => a.alias === resolvedAlias) ?? entry;
}

export async function setDefaultAccountAtomic(params: {
  accountsPath: string;
  legacyCredentialsPath?: string;
  alias: string;
}): Promise<AccountCredentials[]> {
  const target = sanitizeAlias(params.alias);
  const accounts = loadAccountsSync(params.accountsPath, params.legacyCredentialsPath);
  if (!accounts.some((a) => a.alias === target)) {
    throw new Error(`Account alias not found: "${target}"`);
  }
  const updated = accounts.map((a) => ({
    ...a,
    is_default: a.alias === target,
  }));
  return writeAccountsFileAtomic(params.accountsPath, updated);
}

export async function removeAccountAtomic(params: {
  accountsPath: string;
  legacyCredentialsPath?: string;
  alias: string;
}): Promise<{ removed: AccountCredentials; remaining: AccountCredentials[] }> {
  const target = sanitizeAlias(params.alias);
  const accounts = loadAccountsSync(params.accountsPath, params.legacyCredentialsPath);
  const found = accounts.find((a) => a.alias === target);
  if (!found) {
    throw new Error(`Account alias not found: "${target}"`);
  }
  const rest = accounts.filter((a) => a.alias !== target);
  const saved = await writeAccountsFileAtomic(params.accountsPath, rest);
  return { removed: found, remaining: saved };
}
