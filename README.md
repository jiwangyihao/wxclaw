# wxclaw

Shared WeChat ClawBot (iLink 3.0) daemon and unified multi-agent CLI for Linux servers.

Enables multiple concurrent AI agents (Antigravity, OMP M1–M9, Claude Code, Codex, cron/shell scripts) to share **one single WeChat ClawBot binding** safely:

- **Single-owner `getupdates` long-poll daemon** (`wxclaw-daemon.service`) — eliminates cursor races and dropped messages.
- **Auto-download & AES-128-ECB decryption** for inbound images, files, videos, and voice (preserving `voice_item.text` STT transcript + SILK audio) into `/root/.local/state/wxclaw/inbox/YYYY-MM-DD/<msg_id>/`.
- **Per-agent independent read cursors** (`--cursor <agent_name>`) backed by SQLite WAL (`wxclaw.sqlite`).
- **Global serialized outbound queue + anti-ban protection** over Unix socket (`/root/.local/state/wxclaw/daemon.sock`):
  - Default **5 messages / 5 minutes** sliding-window limit + 2s minimum spacing.
  - Automatic 1-item-per-`sendmessage` split (`--text` + `--file` split cleanly).
  - **Silent risk-control circuit breaker**: if `sendmessage` returns `ret=0` without a lossless uint64 `message_id`, immediately trips `risk_control_tripped` with **zero auto-retries**.

## Quick Start

```bash
# 1. Check daemon status
wxclaw status --json

# 2. Bind WeChat ClawBot (renders terminal QR + saves /root/.local/state/wxclaw/login-qr.png)
wxclaw login

# 3. Read unread messages per agent (independent cursors)
wxclaw inbox --cursor antigravity --unread --json
wxclaw ack --cursor antigravity --up-to <seq_or_msg_id> --json

# 4. List downloaded inbound files
wxclaw files --limit 20 --json

# 5. Stream incoming messages as NDJSON
wxclaw watch --cursor omp-m1 --jsonl

# 6. Send text and/or arbitrary files (PDF, DOCX, PNG, MP4, ZIP, etc.)
wxclaw send --text "Report ready" --file /abs/path/report.pdf --agent omp-m1 --json

# 7. Manually reset circuit breaker after cooldown (if ever tripped)
wxclaw circuit-reset --json
```

## Development & Testing

```bash
bun test
bun run typecheck
```
