---
name: wxclaw-chat
description: >-
  Connect any AI coding agent (Antigravity, Claude Code, Codex, OMP, Cursor,
  etc.) to WeChat via the local `wxclaw` daemon for a live, low-latency,
  reactive bidirectional WeChat chat loop. Use when the user asks to connect to
  WeChat/微信 (ClawBot), listen for incoming WeChat messages/images/files,
  reply or deliver files over WeChat, bind a new WeChat ClawBot account, or
  operate as a WeChat-controlled assistant.
---

# `wxclaw-chat` — Live Bidirectional WeChat Command Loop

Turn any AI agent into a responsive WeChat-connected assistant backed by the
shared local `wxclaw` daemon (`iLink 3.0`), using zero-token-overhead reactive
background watching via [wxclaw_watch.py](./scripts/wxclaw_watch.py).

---

## Quick Bootstrap (3 Steps)

### Step 1: Verify Daemon & Bound Accounts

```bash
wxclaw status --json
wxclaw accounts --json
```

- **Daemon not running**: start `wxclaw daemon` in the background (or `sudo systemctl start wxclaw-daemon.service` on Linux).
- **No account bound (or adding a new account)**:
  ```bash
  wxclaw login --account main
  ```
  `wxclaw login` renders an ASCII QR code in the terminal **and** saves a PNG to `~/.local/state/wxclaw/login-qr-<alias>.png` (and `login-qr.png`). Share/display that PNG for the user to scan. Once confirmed, `wxclaw` hot-reloads the running daemon automatically.
- **24-hour reply window**: Ask the user to send at least one message to the bot in WeChat so `window_active: true` (`has_context_token: true`) is active for their `peer_id`.

### Step 2: Pick a Unique Cursor Name

Choose a unique, stable `--cursor <agent-id>` for this agent (for example `claude-repo-a`, `codex-reviewer`, `agy-ops`).

- **NEVER reuse another live agent's cursor** (e.g. existing production cursors such as `tier0-antigravity`, `mom`, `mom2`).
- On first attach to an already-active account, include `--from-now` so an uninitialized cursor (`cursor_seq == 0`) fast-forwards to `latest_seq` instead of replaying old history. (Once `cursor_seq > 0`, `--from-now` is a no-op and never drops unread messages.)

### Step 3: Arm the Reactive Watcher & Wait

Launch [wxclaw_watch.py](./scripts/wxclaw_watch.py) in the background (replace `<skill_dir>` with the directory containing this `SKILL.md`):

```bash
python3 <skill_dir>/scripts/wxclaw_watch.py \
  --account main \
  --cursor <agent-id> \
  --from-now \
  --print-ack-cmd
```

- **Antigravity**: run via `run_command` with `WaitMsBeforeAsync: 500`, `IsDaemon: true`, then **end your turn** (call no more tools). The script exits `0` the instant an unread message arrives, waking you reactively with zero polling tokens.
- **Claude Code / Codex / OMP / Cursor**: start the command as a background shell task and wait for its completion notification (or run `--once --json` for manual single-shot checks).

---

## The 4-Stage Communication Protocol

Follow this exact four-stage rhythm on every WeChat wakeup for a crisp, reliable user experience:

### Stage 1: Instant Ack & Re-arm (Strict Ordering!)

When `wxclaw_watch.py` exits with `WXCLAW_INBOUND_READY`:

1. **Ack FIRST** — run the exact `ACK_CMD` printed by the watcher:
   ```bash
   wxclaw ack --account <acc> --cursor <agent-id> --up-to <max_seq>
   ```
   > **CRITICAL ORDERING**: Always run `wxclaw ack` **BEFORE** re-arming `wxclaw_watch.py`. Re-arming before `ack` causes an immediate duplicate wakeup on the exact same message!
   > *(Note: pass `--account <acc>` if you watched a specific account; omit `--account` ONLY if you watched with `--account all`.)*

2. **Send immediate brief ack to the user** (within seconds, so they know you are on it):
   ```bash
   wxclaw send --account <acc> --to "<peer_id>" --agent <agent-id> --wait \
     --text "收到，马上处理..."
   ```

3. **Re-arm the watcher immediately** (after `ack` succeeds) so any follow-up instructions sent while you work are captured right away.

### Stage 2: Execute / Delegate & Inspect Attachments

- Execute the user's request directly, or delegate long/parallel work to subagents.
- If the inbound message contains `ATTACHMENT [...] -> /abs/path` with `status=downloaded`, read images, PDFs, or documents directly from that local path (e.g. via `read_file`).
- Voice messages include WeChat's automatic speech-to-text transcription in `TEXT:`.
- Quoted replies include the referenced message in `QUOTE:`.

### Stage 3: Milestone Updates & Rate-Limit Etiquette

WeChat ClawBot enforces a strict **`5 items / 300s` (5 minutes)** sliding window per account (plus a `2s` minimum send interval), with **1 slot reserved for `urgent` priority** (`normal` sends use up to `4/5`, keeping the 5th slot instantly available for urgent pushes):

- **ALWAYS pass `--wait`** to `wxclaw send` so the daemon queues cleanly instead of failing with `429 rate_limited`.
- **Use `--priority urgent`** ONLY for truly time-sensitive pushes (e.g., login QR codes, critical alerts) so they jump ahead of queued normal messages and can use the reserved 5th slot.
- **Batch related updates** into one concise message instead of sending many short fragments. For multi-minute tasks, keep it to: instant ack → optional 1 mid-task progress note → final result.
- **Send images, PDFs, or any file with `--file /abs/path`** (repeatable: `--file a.png --file b.pdf`).
  - **NEVER pass `--image`** (that flag does not exist). `wxclaw send --file` auto-detects image/video/file MIME types and runs the official 4-step AES-128-ECB CDN upload automatically.
- **Item budgeting**: `--text "..." --file a.png` counts as **2 items** (`text` + `file`). Text longer than 1,800 characters is auto-chunked into multiple items.

---

## Fast-Push Token Pattern (Time-Sensitive QR Codes & Remote Scripts)

For ultra-time-sensitive items like **login QR codes (which expire in 30–60s)**, browser-automation screenshots, or remote scripts running on other machines (e.g., over Tailscale), **DO NOT relay images back through multi-hop LLM agents**! Instead, have the controlling agent mint a **scoped, short-lived Push Capability Token** and let the script push directly to `wxclaw`'s local/Tailscale HTTP gateway (`POST /v1/push`) the instant the QR is captured:

1. **Mint a short-lived urgent token** (defaults `--to` to the account's `owner_user_id`; raw token is shown **once** and only its SHA-256 hash is stored in SQLite):
   ```bash
   wxclaw token create \
     --account main \
     --ttl 10m \
     --max-uses 3 \
     --priority urgent \
     --scope send_text,send_file \
     --label login-qr \
     --json
   ```
   The JSON output returns `token_id`, `token`, `push_url` (`http://127.0.0.1:18791/v1/push`), `tailscale_push_url` (if bound on Tailscale), and a ready-to-use `curl_example`.

2. **Push directly from the capture script** (bypassing all LLM hops, with a fast local non-blank check first):
   ```bash
   # Pass token via env var (never echo to logs or WeChat!)
   # Quick local non-empty check before pushing:
   test -s /tmp/qr.png && curl -fsS -X POST \
     -H "Authorization: Bearer $WXCLAW_PUSH_TOKEN" \
     -F "file=@/tmp/qr.png" \
     -F "text=请30秒内扫码登录" \
     "$WXCLAW_PUSH_URL"
   ```
   For text-only alerts from any script or language:
   ```bash
   curl -fsS -X POST \
     -H "Authorization: Bearer $WXCLAW_PUSH_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"text":"训练完成，AUC=0.942"}' \
     "$WXCLAW_PUSH_URL"
   ```

3. **Manage or revoke tokens anytime**:
   ```bash
   wxclaw token list [--account main] [--all] [--json]
   wxclaw token revoke <token_id> [--json]
   ```

> **Security**: The HTTP push gateway (`GET /v1/health`, `POST /v1/push`) binds **only** to loopback/private/Tailscale interfaces (refuses `0.0.0.0` or public IPs by default), locks each token to a single `(account, peer_id)`, enforces scopes (`send_text`, `send_file`), TTL, `max_uses`, and circuit-breaker checks, and deletes uploaded temp files immediately after CDN transfer.

### Stage 4: Origin-Channel Delivery

- Deliver final answers and generated files (`--file /abs/path`) back to the **exact origin `--account` and `--to <peer_id>`** from the triggering message.
- Mirror a concise summary in your local agent chat transcript.
- Confirm the background watcher is still armed, then end your turn to wait for the next message.

---

## Multi-Account & Multi-Agent Isolation

Multiple agents can safely share one `wxclaw daemon` simultaneously:

| Pattern | Watch Command | Ack Command | Use Case |
| --- | --- | --- | --- |
| **Single account** (recommended) | `--account main --cursor my-agent` | `wxclaw ack --account main --cursor my-agent --up-to <seq>` | Dedicated agent for one WeChat bot (`main`, `work`, `mom`, etc.) |
| **All accounts** (unified) | `--account all --cursor my-agent` | `wxclaw ack --cursor my-agent --up-to <seq>` | Single coordinator handling multiple bound accounts; **always reply using each message's `account` and `peer_id`** |

- Cursor state is keyed by `(cursor_name, account_scope)` in SQLite (`account_scope=""` for `--account all`). Keep `--account` identical between `watch`/`inbox` and `ack`.
- All outbound `wxclaw send` calls pass through per-account FIFO queues inside `wxclaw daemon`, so concurrent agents never collide or double-poll iLink.

---

## Safety Redlines & Troubleshooting

1. **Owner-only by default**: Keep `wxclaw_watch.py` in default owner-only mode so stray non-owner chats cannot trigger agent actions. Only add `--all-senders` if the user explicitly requests it.
2. **Never send secrets**: Never echo API keys, bot tokens, passwords, private keys, or OTPs over WeChat.
3. **Visually inspect images before sending**: Before sending generated screenshots, plots, or diagrams via `--file`, inspect them locally (e.g. `read_file`) to ensure they rendered cleanly.
4. **24h window expired (`window_expired` / `no_context_token`)**: WeChat iLink only permits replies within 24 hours of the user's last inbound message. Ask the user to send any message to the bot in WeChat to refresh the window.
5. **Circuit breaker tripped (`risk_control_tripped`)**: If WeChat silently drops a message (`ret=0` without `message_id`), `wxclaw` halts outbound sends for that account with **zero automatic retries**. Never loop retries — notify the user locally, wait for cooldown, and only run `wxclaw circuit-reset --account <alias>` after confirmation.
6. **Watcher verification (read-only)**: Test connectivity safely without touching any cursor:
   ```bash
   python3 <skill_dir>/scripts/wxclaw_watch.py --account main --cursor smoke-check --once --json
   ```

---

## Quick Reference

### `wxclaw_watch.py` Flags

| Flag | Default | Purpose |
| --- | --- | --- |
| `--cursor <name>` | `$WXCLAW_CURSOR` or auto | Unique agent cursor name (always set explicitly) |
| `--account <alias>` | `main` | Account alias (`all` or `*` for all bound accounts) |
| `--interval <sec>` | `2.0` | Poll interval in seconds (min `0.5`) |
| `--peer <peer_id>` | *(any)* | Optional filter for one specific peer |
| `--all-senders` | `false` | Allow non-owner inbound senders (off by default for safety) |
| `--from-now` | `false` | Fast-forward brand-new cursor (`cursor_seq=0`) to `latest_seq` |
| `--once` | `false` | Single read-only check; prints result and exits `0` |
| `--json` | `false` | Pure JSON stdout (`event`, `messages`, `max_seq`, `ack_cmd`) |
| `--print-ack-cmd` | `false` | Print exact `ACK_CMD: wxclaw ack ...` line in text output |

### Core `wxclaw` CLI Commands

```bash
wxclaw status [--account <alias>] [--json]
wxclaw accounts [--json]
wxclaw login [--account <alias>] [--default] [--timeout 180] [--json]
wxclaw inbox [--account <alias>] [--cursor <agent>] [--unread] [--limit N] [--peer <id>] [--since 1h] [--json]
wxclaw files [--account <alias>] [--limit N] [--since 24h] [--json]
wxclaw ack [--account <alias>] --cursor <agent> --up-to <seq> [--json]
wxclaw send [--account <alias>] [--to <peer_id>] [--text "..."] [--stdin] [--file /abs/path]... [--agent <name>] [--priority normal|urgent] [--wait] [--json]
wxclaw token create [--account <alias>] [--to <peer_id>] [--ttl 10m] [--max-uses 3] [--priority urgent|normal] [--scope send_text,send_file] [--label <name>] [--json]
wxclaw token list [--account <alias>] [--all] [--json]
wxclaw token revoke <token_id> [--json]
```
