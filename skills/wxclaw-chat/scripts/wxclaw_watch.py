#!/usr/bin/env python3
# SPDX-License-Identifier: MPL-2.0
"""Reactive WeChat ClawBot inbox watcher for AI coding agents.

Polls the local `wxclaw` daemon over its Unix domain socket (via the `wxclaw` CLI).
As soon as one or more matching unread inbound messages arrive, prints a structured
summary (text, quoted message, downloaded attachment paths, optional exact `ack`
command, and raw JSON) and exits 0 so background task runners wake the agent
reactively with zero token polling overhead.

Zero third-party dependencies (Python 3.9+ stdlib only).
"""
from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def ms_to_iso(ms: Any) -> str:
    if isinstance(ms, (int, float)) and ms > 0:
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return "-"


def derive_default_cursor() -> str:
    env_cursor = os.environ.get("WXCLAW_CURSOR", "").strip()
    if env_cursor:
        return env_cursor
    cwd_name = Path.cwd().name or "home"
    user = getpass.getuser() or "agent"
    raw = f"agent-{user}-{cwd_name}".lower()
    slug = re.sub(r"[^a-z0-9_-]+", "-", raw).strip("-")
    return slug[:48] or "agent-default"


def resolve_wxclaw_bin(explicit: str | None) -> str:
    if explicit:
        return explicit
    found = shutil.which("wxclaw")
    if found:
        return found
    for candidate in ("/usr/local/bin/wxclaw", os.path.expanduser("~/.bun/bin/wxclaw")):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return "wxclaw"


def run_wxclaw_json(cmd: list[str], timeout_sec: float = 15.0) -> tuple[dict[str, Any] | None, str | None]:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_sec)
    except FileNotFoundError:
        return None, f"wxclaw binary not found: {cmd[0]}"
    except subprocess.TimeoutExpired:
        return None, f"command timed out after {timeout_sec}s: {' '.join(cmd)}"
    except Exception as exc:
        return None, f"failed to invoke wxclaw: {exc}"

    stdout = res.stdout.strip()
    if stdout:
        try:
            parsed = json.loads(stdout)
            if isinstance(parsed, dict):
                if res.returncode == 0 and parsed.get("ok", True):
                    return parsed, None
                err_msg = parsed.get("error") or f"wxclaw returned status {res.returncode}"
                return None, str(err_msg)
        except json.JSONDecodeError:
            pass

    stderr = res.stderr.strip()
    return None, stderr or f"wxclaw exited with code {res.returncode}"


def fetch_owner_peers(wxclaw_bin: str) -> tuple[set[tuple[str, str]] | None, str | None]:
    data, err = run_wxclaw_json([wxclaw_bin, "accounts", "--json"])
    if data is None:
        return None, err
    owners: set[tuple[str, str]] = set()
    for acc in data.get("accounts", []):
        alias = acc.get("alias")
        owner = acc.get("owner_user_id")
        if alias and owner:
            owners.add((alias, owner))
        for peer in acc.get("peers", []):
            if peer.get("is_owner") and peer.get("peer_id") and alias:
                owners.add((alias, peer["peer_id"]))
    return owners, None


def build_ack_argv(wxclaw_bin: str, account_arg: str | None, cursor: str, up_to: int) -> list[str]:
    cmd = [wxclaw_bin, "ack"]
    if account_arg:
        cmd.extend(["--account", account_arg])
    cmd.extend(["--cursor", cursor, "--up-to", str(up_to)])
    return cmd


def format_ack_cmd(account_arg: str | None, cursor: str, up_to: int) -> str:
    parts = ["wxclaw", "ack"]
    if account_arg:
        parts.extend(["--account", account_arg])
    parts.extend(["--cursor", cursor, "--up-to", str(up_to)])
    return " ".join(shlex.quote(p) for p in parts)


def format_messages_human(
    messages: list[dict[str, Any]],
    *,
    cursor: str,
    account_label: str,
    max_seq: int,
    ack_cmd: str,
    print_ack_cmd: bool,
) -> str:
    lines: list[str] = [
        f"WXCLAW_INBOUND_READY count={len(messages)} max_seq={max_seq} cursor={cursor} account={account_label}"
    ]
    for m in messages:
        acc = m.get("account", "-")
        seq = m.get("seq", "-")
        peer = m.get("peer_id", "-")
        mtype = m.get("msg_type", "unknown")
        ts = ms_to_iso(m.get("created_at_ms"))
        text = m.get("text") or ""
        qtext = m.get("quote_text")
        atts = m.get("attachments") or []

        lines.append(f"--- MSG seq={seq} account={acc} peer={peer} type={mtype} time={ts} ---")
        if qtext:
            lines.append(f"QUOTE: {qtext}")
        if text:
            lines.append(f"TEXT: {text}")
        elif not atts:
            lines.append("TEXT: (empty)")

        for att in atts:
            kind = att.get("kind", "file")
            name = att.get("original_name") or "(unnamed)"
            size = att.get("size_bytes", 0)
            mime = att.get("mime_type") or "application/octet-stream"
            status = att.get("status", "unknown")
            local_path = att.get("local_path") or ""
            att_err = att.get("error") or ""
            target = local_path if local_path else f"(error: {att_err or 'unavailable'})"
            lines.append(f"ATTACHMENT [{kind}] {name} ({size}B, {mime}, status={status}) -> {target}")

    if print_ack_cmd:
        lines.append(f"ACK_CMD: {ack_cmd}")
    lines.append("RAW_JSON: " + json.dumps(messages, ensure_ascii=False))
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="wxclaw_watch.py",
        description=(
            "Reactive WeChat ClawBot inbox watcher for AI agents. Exits 0 as soon as "
            ">=1 matching unread inbound message arrives."
        ),
    )
    ap.add_argument(
        "--cursor",
        default=None,
        help=(
            "Unique agent cursor name (recommended: explicit stable ID like 'claude-main' or "
            "'agy-dev'; defaults to $WXCLAW_CURSOR or auto-derived from user+cwd)."
        ),
    )
    ap.add_argument(
        "--account",
        default="main",
        help="Account alias to watch (default: 'main'). Pass 'all' or '*' to watch all bound accounts.",
    )
    ap.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Polling interval in seconds (default: 2.0, min: 0.5).",
    )
    ap.add_argument(
        "--peer",
        default=None,
        help="Optional peer_id filter (e.g. 'o9cq...@im.wechat').",
    )
    ap.add_argument(
        "--all-senders",
        action="store_true",
        help="Wake on inbound messages from ANY sender (default: owner-only for safety).",
    )
    ap.add_argument(
        "--from-now",
        action="store_true",
        help=(
            "If the cursor is brand-new (cursor_seq == 0) and backlog exists, advance the cursor "
            "to latest_seq before watching so old history is not replayed. No-op if cursor_seq > 0 "
            "or in --once mode."
        ),
    )
    ap.add_argument(
        "--once",
        action="store_true",
        help="Check once (read-only, never mutates cursors) and exit 0 immediately.",
    )
    ap.add_argument(
        "--json",
        action="store_true",
        help="Emit pure machine-readable JSON to stdout.",
    )
    ap.add_argument(
        "--print-ack-cmd",
        action="store_true",
        help="Print the exact 'wxclaw ack ...' command line for the received max_seq.",
    )
    ap.add_argument(
        "--wxclaw",
        default=None,
        help="Path to the wxclaw CLI binary (default: auto-detected from PATH).",
    )
    return ap


def main() -> int:
    ap = build_parser()
    args = ap.parse_args()

    cursor = (args.cursor or "").strip()
    auto_derived = False
    if not cursor:
        cursor = derive_default_cursor()
        auto_derived = True

    account_raw = (args.account or "main").strip()
    account_arg: str | None = None if account_raw.lower() in ("all", "*") else account_raw
    account_label = account_arg or "ALL"
    interval = max(0.5, float(args.interval))
    wxclaw_bin = resolve_wxclaw_bin(args.wxclaw)

    def handle_signal(signum: int, _frame: Any) -> None:
        print(f"[wxclaw_watch] stopped by signal {signum}", file=sys.stderr, flush=True)
        sys.exit(128 + signum)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    if auto_derived:
        print(
            f"[wxclaw_watch] note: --cursor not specified; using auto-derived cursor '{cursor}'. "
            "Pass an explicit --cursor <agent-id> for stable multi-agent isolation.",
            file=sys.stderr,
            flush=True,
        )

    inbox_cmd = [wxclaw_bin, "inbox", "--cursor", cursor, "--unread", "--json"]
    if account_arg:
        inbox_cmd.extend(["--account", account_arg])
    if args.peer:
        inbox_cmd.extend(["--peer", args.peer])

    # Optional --from-now initialization (watch mode only; never mutates in --once mode).
    if args.from_now and not args.once:
        probe, probe_err = run_wxclaw_json(inbox_cmd)
        if probe is not None:
            cseq = probe.get("cursor_seq") or 0
            lseq = probe.get("latest_seq") or 0
            if cseq == 0 and lseq > 0:
                ack_argv = build_ack_argv(wxclaw_bin, account_arg, cursor, int(lseq)) + ["--json"]
                _, ack_err = run_wxclaw_json(ack_argv)
                if ack_err:
                    print(f"[wxclaw_watch] warning: --from-now ack failed: {ack_err}", file=sys.stderr, flush=True)
                else:
                    print(
                        f"[wxclaw_watch] initialized new cursor '{cursor}' (account={account_label}) to seq={lseq}",
                        file=sys.stderr,
                        flush=True,
                    )
        elif probe_err:
            print(f"[wxclaw_watch] warning: initial probe failed ({probe_err}); will retry", file=sys.stderr, flush=True)

    if not args.once:
        sender_mode = "all-senders" if args.all_senders else "owner-only"
        banner_stream = sys.stderr if args.json else sys.stdout
        print(
            f"[wxclaw_watch] armed @ {utc_now_str()} "
            f"(cursor={cursor}, account={account_label}, peer={args.peer or 'ANY'}, "
            f"interval={interval}s, filter={sender_mode})",
            file=banner_stream,
            flush=True,
        )

    cached_owners: set[tuple[str, str]] | None = None
    last_error: str | None = None

    while True:
        inbox, inbox_err = run_wxclaw_json(inbox_cmd)
        if inbox is None:
            if args.once:
                if args.json:
                    print(json.dumps({"ok": False, "error": inbox_err, "cursor": cursor, "account": account_label}, ensure_ascii=False))
                else:
                    print(f"[wxclaw_watch] error: {inbox_err}", file=sys.stderr, flush=True)
                return 1
            if inbox_err != last_error:
                print(
                    f"[wxclaw_watch] transient error @ {utc_now_str()}: {inbox_err} (retrying every {interval}s)",
                    file=sys.stderr,
                    flush=True,
                )
                last_error = inbox_err
            time.sleep(interval)
            continue

        if last_error is not None:
            print(f"[wxclaw_watch] reconnected @ {utc_now_str()}", file=sys.stderr, flush=True)
            last_error = None

        msgs: list[dict[str, Any]] = inbox.get("messages") or []
        cursor_seq = inbox.get("cursor_seq")
        latest_seq = inbox.get("latest_seq")

        matching: list[dict[str, Any]] = []
        owners_unavailable = False

        if msgs:
            inbound_msgs = [
                m
                for m in msgs
                if m.get("direction") == "inbound"
                and (not account_arg or m.get("account") == account_arg)
                and (not args.peer or m.get("peer_id") == args.peer)
            ]

            if args.all_senders:
                matching = inbound_msgs
            elif inbound_msgs:
                owners, owners_err = fetch_owner_peers(wxclaw_bin)
                if owners is not None:
                    cached_owners = owners
                elif cached_owners is None:
                    owners_unavailable = True
                    if args.once:
                        if args.json:
                            print(
                                json.dumps(
                                    {
                                        "ok": False,
                                        "error": f"cannot verify owner peers: {owners_err}",
                                        "cursor": cursor,
                                        "account": account_label,
                                    },
                                    ensure_ascii=False,
                                )
                            )
                        else:
                            print(
                                f"[wxclaw_watch] error: cannot verify owner peers ({owners_err}). "
                                "Ensure wxclaw daemon is running or pass --all-senders.",
                                file=sys.stderr,
                                flush=True,
                            )
                        return 1
                    if owners_err != last_error:
                        print(
                            f"[wxclaw_watch] warning: cannot fetch owner peers ({owners_err}); waiting before delivering",
                            file=sys.stderr,
                            flush=True,
                        )
                        last_error = owners_err

                if not owners_unavailable:
                    effective_owners = cached_owners or set()
                    matching = [
                        m
                        for m in inbound_msgs
                        if (m.get("account"), m.get("peer_id")) in effective_owners
                    ]

        if matching:
            max_seq = max(int(m.get("seq", 0)) for m in matching)
            ack_cmd = format_ack_cmd(account_arg, cursor, max_seq)
            if args.json:
                payload = {
                    "ok": True,
                    "event": "messages",
                    "cursor": cursor,
                    "account": account_label,
                    "cursor_seq": cursor_seq,
                    "latest_seq": latest_seq,
                    "unread_count": len(matching),
                    "max_seq": max_seq,
                    "ack_cmd": ack_cmd,
                    "messages": matching,
                }
                print(json.dumps(payload, ensure_ascii=False, indent=2), flush=True)
            else:
                print(
                    format_messages_human(
                        matching,
                        cursor=cursor,
                        account_label=account_label,
                        max_seq=max_seq,
                        ack_cmd=ack_cmd,
                        print_ack_cmd=args.print_ack_cmd,
                    ),
                    flush=True,
                )
            return 0

        if args.once:
            if args.json:
                payload = {
                    "ok": True,
                    "event": "empty",
                    "cursor": cursor,
                    "account": account_label,
                    "cursor_seq": cursor_seq,
                    "latest_seq": latest_seq,
                    "unread_count": 0,
                    "max_seq": None,
                    "ack_cmd": None,
                    "messages": [],
                }
                print(json.dumps(payload, ensure_ascii=False, indent=2), flush=True)
            else:
                print(
                    f"WXCLAW_NO_UNREAD cursor={cursor} account={account_label} "
                    f"cursor_seq={cursor_seq} latest_seq={latest_seq}",
                    flush=True,
                )
            return 0

        # In watch mode, if only filtered-out (non-owner / non-matching) messages existed
        # and owner verification succeeded, advance cursor past them so we don't spin.
        if msgs and not owners_unavailable and not args.peer:
            skipped_max = max(int(m.get("seq", 0)) for m in msgs)
            if skipped_max > 0:
                ack_argv = build_ack_argv(wxclaw_bin, account_arg, cursor, skipped_max) + ["--json"]
                run_wxclaw_json(ack_argv)

        time.sleep(interval)


if __name__ == "__main__":
    sys.exit(main())
