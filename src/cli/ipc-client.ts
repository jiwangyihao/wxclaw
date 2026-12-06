import fs from "node:fs";

export interface IpcResponse<T = unknown> {
  status: number;
  data: T;
}

export class DaemonUnavailableError extends Error {
  constructor(socketPath: string, cause?: unknown) {
    super(
      `Cannot connect to wxclaw daemon at ${socketPath}. Is wxclaw-daemon.service running?${cause ? ` (${cause instanceof Error ? cause.message : String(cause)})` : ""}`,
    );
    this.name = "DaemonUnavailableError";
  }
}

export async function ipcRequest<T = unknown>(params: {
  socketPath: string;
  method: "GET" | "POST";
  path: string;
  body?: unknown;
  timeoutMs?: number;
}): Promise<IpcResponse<T>> {
  if (!fs.existsSync(params.socketPath)) {
    throw new DaemonUnavailableError(params.socketPath);
  }

  const controller = params.timeoutMs ? new AbortController() : undefined;
  const timer =
    controller && params.timeoutMs ? setTimeout(() => controller.abort(), params.timeoutMs) : undefined;

  try {
    const res = await fetch(`http://wxclaw.local${params.path}`, {
      unix: params.socketPath,
      method: params.method,
      headers: params.body !== undefined ? { "Content-Type": "application/json" } : undefined,
      body: params.body !== undefined ? JSON.stringify(params.body) : undefined,
      ...(controller ? { signal: controller.signal } : {}),
    });
    const text = await res.text();
    let data: T;
    try {
      data = JSON.parse(text) as T;
    } catch {
      data = { ok: res.ok, raw: text } as unknown as T;
    }
    return { status: res.status, data };
  } catch (err) {
    throw new DaemonUnavailableError(params.socketPath, err);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export async function ipcWatchStream(params: {
  socketPath: string;
  account?: string;
  cursor?: string;
  signal?: AbortSignal;
  onLine: (line: string) => void;
}): Promise<void> {
  if (!fs.existsSync(params.socketPath)) {
    throw new DaemonUnavailableError(params.socketPath);
  }

  const qs = new URLSearchParams();
  if (params.account) qs.set("account", params.account);
  if (params.cursor) qs.set("cursor", params.cursor);
  const queryStr = qs.toString() ? `?${qs.toString()}` : "";
  const res = await fetch(`http://wxclaw.local/v1/watch${queryStr}`, {
    unix: params.socketPath,
    method: "GET",
    signal: params.signal,
  });

  if (!res.ok || !res.body) {
    throw new Error(`Watch stream failed with HTTP ${res.status}`);
  }

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let newlineIdx = buffer.indexOf("\n");
      while (newlineIdx !== -1) {
        const line = buffer.slice(0, newlineIdx).trim();
        buffer = buffer.slice(newlineIdx + 1);
        if (line) {
          params.onLine(line);
        }
        newlineIdx = buffer.indexOf("\n");
      }
    }
  } catch (err) {
    if (params.signal?.aborted) return;
    throw err;
  } finally {
    try {
      await reader.cancel();
    } catch {
      // Ignore
    }
  }
}
