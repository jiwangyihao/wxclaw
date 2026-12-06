# wxclaw

Shared **multi-account** WeChat ClawBot (iLink 3.0) daemon and unified multi-agent CLI for Linux servers.

Enables multiple concurrent AI agents (Antigravity, OMP M1–M9, Claude Code, Codex, cron/shell scripts) to share **one or multiple WeChat ClawBot bindings** concurrently inside a single `wxclaw-daemon.service`:

- **Multi-account concurrent `getupdates` long-pollers** — each bound WeChat ClawBot runs its own isolated `getupdates` loop & `get_updates_buf` cursor inside one lightweight Bun daemon.
- **Auto-download & AES-128-ECB decryption** for inbound images, files, videos, and voice (preserving `voice_item.text` STT transcript + SILK audio) into `/root/.local/state/wxclaw/inbox/<account>/YYYY-MM-DD/<msg_id>/`.
- **Per-agent independent read cursors** (`--cursor <agent_name>`) backed by SQLite WAL (`wxclaw.sqlite`), supporting both unified cross-account inbox and `--account <alias>` filtered inbox.
- **Per-account serialized outbound queue + anti-ban protection** over Unix socket (`/root/.local/state/wxclaw/daemon.sock`):
  - Independent **5 messages / 5 minutes** sliding-window limit + 2s minimum spacing per account.
  - Independent `context_token` & 24h window tracking keyed by `(account_alias, peer_id)`.
  - Automatic 1-item-per-`sendmessage` split (`--text` + `--file` split cleanly).
  - **Per-account silent risk-control circuit breaker**: if `sendmessage` returns `ret=0` without a lossless uint64 `message_id`, immediately trips `risk_control_tripped` for that account only with **zero auto-retries**.

## Quick Start

```bash
# 1. Bind first WeChat ClawBot account (becomes default automatically)
wxclaw login --account main

# 2. Bind a second WeChat ClawBot account (runs concurrently without interrupting 'main'!)
wxclaw login --account work

# 3. Inspect daemon & all bound accounts
wxclaw accounts --json
wxclaw status --json
wxclaw status --account work --json

# 4. Switch default account or remove an account (historical messages preserved)
wxclaw account default work
wxclaw account remove work

# 5. Read unified inbox across all accounts OR filter by --account
wxclaw inbox --cursor antigravity --unread --json
wxclaw inbox --account work --cursor antigravity --unread --json
wxclaw ack --cursor antigravity --up-to <seq_or_msg_id> --json
wxclaw ack --account work --cursor antigravity --up-to <seq_or_msg_id> --json

# 6. List downloaded inbound files / watch NDJSON stream
wxclaw files --limit 20 --json
wxclaw files --account work --limit 20 --json
wxclaw watch --cursor omp-m1 --json
wxclaw watch --account work --cursor omp-m1 --json

# 7. Send text and/or arbitrary files (auto-routes by --to/default, or explicit --account)
wxclaw send --to <user_id> --text "Report ready" --file /abs/path/report.pdf --agent omp-m1 --json
wxclaw send --account work --to <user_id> --text "Update from work bot" --agent omp-m2 --json

# 8. Manually reset circuit breaker after cooldown (per-account or --all)
wxclaw circuit-reset --account main --json
wxclaw circuit-reset --all --json
```

## Development & Testing

```bash
bun test
bun run typecheck
```
