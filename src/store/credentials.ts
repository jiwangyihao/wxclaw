import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import type { Credentials } from "../protocol/types.ts";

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

export function loadCredentialsSync(credentialsPath: string): Credentials | null {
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

export function getLocalTokenListSync(credentialsPath: string): string[] {
  const existing = loadCredentialsSync(credentialsPath);
  if (!existing) return [];
  const merged = [existing.bot_token, ...(existing.local_token_history ?? [])];
  const deduped: string[] = [];
  for (const tok of merged) {
    if (tok && !deduped.includes(tok)) {
      deduped.push(tok);
      if (deduped.length >= 10) break;
    }
  }
  return deduped;
}

/**
 * Atomically persist credentials to credentials.json with 0600 permissions.
 * Preserves up to 10 recent tokens in local_token_history to prevent accidental unbind.
 */
export async function saveCredentialsAtomic(
  credentialsPath: string,
  creds: Omit<Credentials, "saved_at_ms" | "local_token_history">,
): Promise<Credentials> {
  const dir = path.dirname(credentialsPath);
  await ensureStateDir(dir);

  const prevHistory = getLocalTokenListSync(credentialsPath);
  const history = [creds.bot_token, ...prevHistory.filter((t) => t !== creds.bot_token)].slice(0, 10);

  const full: Credentials = {
    ...creds,
    saved_at_ms: Date.now(),
    local_token_history: history,
  };

  const tmpPath = `${credentialsPath}.tmp.${process.pid}.${Date.now()}`;
  const content = `${JSON.stringify(full, null, 2)}\n`;
  await fsp.writeFile(tmpPath, content, { mode: 0o600, encoding: "utf-8" });
  try {
    await fsp.chmod(tmpPath, 0o600);
  } catch {
    // Ignore on non-POSIX
  }
  await fsp.rename(tmpPath, credentialsPath);
  try {
    await fsp.chmod(credentialsPath, 0o600);
  } catch {
    // Ignore on non-POSIX
  }
  return full;
}
