# wxclaw

> **共享式多账号微信 ClawBot 守护进程与统一多 Agent CLI**
>
> *A lightweight local daemon & unified CLI that lets multiple AI agents, scripts, and cron jobs safely share one or more WeChat ClawBot (iLink 3.0) bindings.*

[![Runtime: Bun](https://img.shields.io/badge/runtime-Bun%20%3E%3D1.1-f9f1e1?logo=bun&logoColor=000)](https://bun.sh)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.x-3178c6?logo=typescript&logoColor=fff)](https://www.typescriptlang.org)
[![Protocol: iLink 3.0](https://img.shields.io/badge/protocol-WeChat%20iLink%203.0-07c160?logo=wechat&logoColor=fff)](#工程保障--engineering-guarantees)
[![License: MPL-2.0](https://img.shields.io/badge/license-MPL--2.0-brightgreen.svg)](./LICENSE)

---

## 为什么需要 `wxclaw`？ / Why `wxclaw`?

当你的电脑或服务器同时运行着多个 AI Agent（如 Claude Code、Codex、Antigravity、定时脚本、监控告警等），它们都需要通过微信和你双向收发消息、汇报结果、传 PDF / 图片 / 压缩包，直接接入微信 ClawBot（iLink 3.0）很快会踩进四个坑：

1. **单 Poller 争抢冲突**：iLink `getupdates` 长轮询协议只允许单一持有者维护 `get_updates_buf` 游标；多个进程各自轮询会导致互相踢下线、漏消息或重复消费。
2. **多 Agent 互相“抢读”**：一个 Agent 读走消息后，另一个 Agent 看不到未读更新；缺乏独立的已读水位线。
3. **文件与多媒体收发繁琐**：图片、视频、语音（含微信转写文字）及任意文件（PDF / DOCX / XLSX / ZIP）均需按官方 iLink C2C CDN 协议进行 AES-128-ECB 四步加解密与分片。
4. **并发乱发触发风控**：多个脚本并发推送很容易击穿频率限制，甚至出现「接口返回 `ret=0` 但没有 `message_id`」的静默风控丢包；一旦盲目重试就会升级封禁。

**`wxclaw` 用“一个本地守护进程 + 一个极简 CLI”一次性解决上述全部问题：**

- **单一守护进程，多账号并发**：单进程内为每个绑定的 ClawBot 启动独立 `AccountWorker` 并发长轮询，新增/重登/移除账号均热更新，不中断其他健康账号。
- **每 Agent 独立未读游标**：用 `--cursor <agent>` 维护各自已读位置，支持跨账号统一收件箱，也支持 `--account <alias>` 分账号独立消费。
- **开箱即用的双向文件传输**：入站图片/文件/视频/语音自动下载解密落盘；出站 `--file` 自动识别类型并完成官方 4 步加密上传，支持任意格式文件。
- **集中限流、紧急预留槽与静默风控熔断**：按账号严格串行发送、默认 `5 条 / 5 分钟` 滑动窗口（预留 `1` 个 `urgent` 紧急槽位，普通消息上限 `4/5`，登录二维码等紧急消息可插队直发）+ `2 秒` 最小间隔、24 小时 `context_token` 窗口预检；检测到静默丢包立即单账号熔断且 **零自动重试**。
- **Fast-Push 能力令牌网关（v0.3.0）**：内置仅绑定私网/回环/Tailscale 的 HTTP 推送接口（`POST /v1/push`）与短生命周期能力令牌（SHA-256 哈希落盘、锁定单账号单联系人、支持 `TTL` / `max_uses` / `scope` / `urgent` 优先级与即时吊销），任意远端脚本或子 Agent 捕获二维码后可一行 `curl -F file=@qr.png` 秒级直发微信，无需经 LLM 层层中转。

---

## 架构概览 / Architecture

```mermaid
flowchart LR
  subgraph Agents["Multiple AI Agents & Scripts"]
    A1["Claude Code"]
    A2["Codex / Antigravity"]
    A3["Cron / Shell Scripts"]
  end

  CLI["wxclaw CLI\n(--cursor / --account / --json)"]

  subgraph Daemon["wxclaw daemon (Single Local Process)"]
    IPC["HTTP over Unix Socket\n~/.local/state/wxclaw/daemon.sock (0600)"]
    W1["AccountWorker: main\ngetupdates + OutboundGuard"]
    W2["AccountWorker: work\ngetupdates + OutboundGuard"]
    WN["AccountWorker: ... N\nIsolated Cursor / RateLimit / Breaker"]
  end

  subgraph Storage["Local State (~/.local/state/wxclaw, 0700)"]
    DB[("SQLite WAL\nwxclaw.sqlite\nmessages / peers / cursors / delivery_log")]
    FILES["Decrypted Inbox Files\ninbox/&lt;account&gt;/YYYY-MM-DD/&lt;msg_id&gt;/"]
    CREDS["accounts.json (0600)"]
  end

  WX["WeChat iLink 3.0 API\n& C2C CDN (AES-128-ECB)"]

  A1 & A2 & A3 --> CLI
  CLI --> IPC
  CLI -. "read-only fallback\n(inbox / read / files)" .-> DB
  IPC --> W1 & W2 & WN
  W1 & W2 & WN <--> WX
  W1 & W2 & WN --> DB
  W1 & W2 & WN --> FILES
  Daemon --- CREDS
```

---

## 3 分钟快速开始 / Quickstart

### 1. 环境准备

- **[Bun](https://bun.sh) `>= 1.1`**（原生使用 `bun:sqlite` 与 `Bun.serve` Unix Domain Socket，零原生 C++ 编译依赖）
- Linux 或 macOS

```bash
# 如尚未安装 Bun
curl -fsSL https://bun.sh/install | bash
```

### 2. 安装 `wxclaw`

```bash
git clone https://github.com/jiwangyihao/wxclaw.git
cd wxclaw
bun install
bun link
```

> 若未使用 `bun link`，也可以直接通过 `bun run cli -- <command>` 调用，或在 `/usr/local/bin/wxclaw` 放置一个极简包装脚本：
> ```bash
> #!/usr/bin/env bash
> exec bun run /path/to/wxclaw/src/cli/index.ts "$@"
> ```

### 3. 启动守护进程

**方式 A：前台启动（快速体验 / 开发调试）**

```bash
wxclaw daemon
# 或 bun run daemon
```

**方式 B：作为 Linux systemd 常驻服务部署（生产推荐）**

仓库已提供可移植的 [`deploy/wxclaw-daemon.service`](./deploy/wxclaw-daemon.service) 模板（支持系统级或 `systemd --user` 用户级安装）：

```bash
# 编辑模板中的 YOUR_USER 和 /path/to/wxclaw 后安装：
sudo cp deploy/wxclaw-daemon.service /etc/systemd/system/wxclaw-daemon.service
sudo systemctl daemon-reload
sudo systemctl enable --now wxclaw-daemon.service

# 查看日志
journalctl -u wxclaw-daemon.service -f
```

### 4. 扫码绑定微信 ClawBot（支持多账号）

```bash
# 绑定第一个账号（自动成为默认账号）
wxclaw login --account main

# 可选：继续绑定第二个账号（与 main 并发运行，互不干扰！）
wxclaw login --account work
```

执行 `wxclaw login` 后会：
- 在终端直接渲染二维码，同时将高清 PNG 保存至 `~/.local/state/wxclaw/login-qr-<alias>.png`（无图形界面时可把 PNG 发给自己扫码）；
- 完整支持微信 iLink 3.0 的全部扫码状态（包括手机验证码 PIN 输入、IDC 重定向、超时自动刷新二维码最多 3 次）；
- 绑定成功后以原子写方式保存到 `accounts.json`（`0600`），并自动通知运行中的 `wxclaw daemon` 热加载该账号，**无需重启守护进程**。

### 5. 收发第一条消息

先在微信里向刚绑定的 ClawBot 发一条消息（例如 `你好` 或一张图片/PDF），开启 24 小时回复窗口，然后运行：

```bash
# 查看守护进程与所有账号状态
wxclaw status

# 读取收件箱
wxclaw inbox --cursor quickstart --unread

# 回复文字并附带任意文件（图片/PDF/ZIP 等）
wxclaw send --text "收到！这是刚生成的分析报告。" --file ./report.pdf --agent quickstart
```

---

## 完整 CLI 命令速查 / CLI Reference

所有命令均支持 `--json` 输出结构化 JSON，方便 AI Agent 和脚本直接解析。当 `wxclaw daemon` 未运行时，`inbox`、`read`、`files` 会自动回退为只读访问本地 SQLite。

### 账号与状态管理

| 命令 | 说明 |
| --- | --- |
| `wxclaw login [--account <alias>] [--default] [--timeout 180] [--json]` | 交互式扫码绑定新账号或续期已有账号；省略 `--account` 时首个账号自动命名为 `main`，后续自动从 Bot ID 派生别名。加 `--default` 将其设为默认账号。 |
| `wxclaw accounts [--json]` | 列出所有已绑定账号、默认标记、状态、限流额度及统计。 |
| `wxclaw account default <alias> [--json]` | 切换默认账号（省略 `--account` 时的优先路由账号）。 |
| `wxclaw account remove <alias> [--json]` | 移除账号并停止其轮询器；**历史消息与已下载附件会完整保留在 SQLite 与 `inbox/` 中**。 |
| `wxclaw status [--account <alias>] [--json]` | 查看守护进程运行状态、各账号轮询健康度、熔断器状态、限流余量与各会话 24h 活跃窗口剩余秒数。 |
| `wxclaw circuit-reset [--account <alias>] [--all] [--json]` | 冷却并人工确认后，手动解除指定账号（或 `--all` 全部账号）的风控熔断状态。 |
| `wxclaw daemon` | 启动常驻守护进程（监听 `~/.local/state/wxclaw/daemon.sock`）。 |

### 收消息与多 Agent 游标

| 命令 | 说明 |
| --- | --- |
| `wxclaw inbox [--account <alias>] [--cursor <agent>] [--unread] [--limit N] [--peer <id>] [--since 1h] [--json]` | 查询入站消息。支持 `--since 30m / 2h / 1d` 或 ISO 时间戳；省略 `--account` 为跨账号统一收件箱。 |
| `wxclaw read <id_or_seq> [--account <alias>] [--json]` | 按本地自增 `seq` 或微信 64 位 `server_msg_id` 读取单条消息详情及附件路径。 |
| `wxclaw files [--account <alias>] [--limit N] [--peer <id>] [--since 24h] [--json]` | 列出已自动下载并解密到本地的入站图片、文件、视频和语音。 |
| `wxclaw ack [--account <alias>] --cursor <agent> --up-to <id_or_seq> [--json]` | 推进指定 Agent 的已读游标（单调递增，不会回退）。统一游标与按 `--account` 游标相互独立。 |
| `wxclaw watch [--account <alias>] [--cursor <agent>] [--json\|--jsonl]` | 订阅实时入站消息流（NDJSON）。传 `--cursor <agent>` 时会先补推未读积压消息，再持续流式输出新消息。 |

### 发消息与文件传输

```bash
wxclaw send \
  [--account <alias>] \
  [--to <peer_id>] \
  [--text "..."] \
  [--stdin] \
  [--file /abs/path]... \
  [--agent <name>] \
  [--priority normal|urgent] \
  [--wait|--no-wait] \
  [--json]
```

- **智能多账号路由**：省略 `--account` 时，若仅绑定一个账号则直接使用；多账号模式下若指定 `--to <peer_id>`，会自动定位唯一拥有该联系人有效 `context_token` 的账号（若多个账号均活跃则优先默认账号，存在歧义时明确返回 `ambiguous_account` 错误，绝不发错账号）。
- **单消息单 Item 自动拆分**：同时传入 `--text` 和多个 `--file`（可重复指定 `--file a.pdf --file b.png`），或超长文本（默认超过 1800 字符按段落/空格切分），守护进程会自动拆分为多条合规的 `sendmessage` 依次发出。
- **优先级队列与紧急预留槽**：总窗口严格保持 `5 条 / 300s`，默认预留 `1` 个 `urgent` 槽位（`normal` 可用 `4/5`，`urgent` 可用 `5/5` 且在队列中插队优先发送，不会被正在 `--wait` 等待窗口的普通消息阻塞）。
- **自动排队等待（`--wait`）**：触发滑动窗口限流时默认立即返回 `429 rate_limited` 及 `retry_after_sec`；加上 `--wait` 则自动在队列中等待下一个可用窗口后继续发送。

### Fast-Push 能力令牌与编程直发网关（v0.3.0）

针对**登录二维码（30~60 秒过期）**、远端主机脚本（如经由 Tailscale 的其他机器）、CI 告警等极高时效性场景，主控 Agent 可快速签发短生命周期、最小权限的 Push Token，并安全分发给任意脚本直接 `POST /v1/push` 推送文本或图片/文件，彻底消除多级 Agent 转发延迟：

| 命令 | 说明 |
| --- | --- |
| `wxclaw token create [--account <alias>] [--to <peer_id>] [--ttl 10m] [--max-uses 3] [--priority urgent\|normal] [--scope send_text,send_file] [--label <name>] [--json]` | 签发能力令牌（省略 `--to` 默认锁定为该账号 `owner_user_id`）。明文 `wxp_...` 仅在创建时返回一次，SQLite 中**仅存 SHA-256 哈希**。 |
| `wxclaw token list [--account <alias>] [--all] [--json]` | 查看令牌元数据（永远不返回明文与哈希）；默认仅显示活跃令牌，加 `--all` 显示已过期/用尽/吊销令牌。 |
| `wxclaw token revoke <token_id> [--json]` | 立即吊销指定令牌。 |

**直接推送示例（远端/本地脚本一行直发，绕过 LLM 中转）：**

```bash
# 1) 主控 Agent 创建 10 分钟有效、最多 3 次、urgent 优先级的二维码直发令牌
wxclaw token create --account main --ttl 10m --max-uses 3 --priority urgent --label login-qr --json

# 2) 脚本捕获二维码后立即直发微信（multipart/form-data 支持图片/文件 + 可选文字）
curl -fsS -X POST \
  -H "Authorization: Bearer $WXCLAW_PUSH_TOKEN" \
  -F "file=@/tmp/login-qr.png" \
  -F "text=请30秒内扫码登录" \
  "http://127.0.0.1:18791/v1/push"

# 3) 或发送纯 JSON 文本通知
curl -fsS -X POST \
  -H "Authorization: Bearer $WXCLAW_PUSH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"text":"部署完成 ✅"}' \
  "http://127.0.0.1:18791/v1/push"
```

> **安全边界**：HTTP 网关默认仅监听 `127.0.0.1:18791`（可通过 `WXCLAW_PUSH_HTTP_HOST=127.0.0.1,100.x.y.z` 同时监听 Tailscale 私网地址），**默认拒绝绑定 `0.0.0.0` 或任何公网 IP**；`GET /v1/health` 仅返回 `{"ok":true,"version":"0.3.0"}` 不泄露任何账号/联系人信息；上传的临时文件存入 `stateDir/tmp-push/`（`0600`）并在上传 CDN 后立即在 `finally` 中清除。

---

## Agent Skill（一键接入任意 AI Agent） / Agent Skill (One-Step Setup)

仓库内置通用 Agent Skill [`skills/wxclaw-chat`](./skills/wxclaw-chat/SKILL.md)（含零依赖反应式监听脚本 [`scripts/wxclaw_watch.py`](./skills/wxclaw-chat/scripts/wxclaw_watch.py)），可让 **Antigravity、Claude Code、Codex、OMP、Cursor** 等任意支持 `SKILL.md` 的 AI 编程助手在几秒内接入微信，建立「微信发指令 → 即时确认 → 后台执行与附件读取 → 阶段汇报与文件交付」的零轮询开销双向对话循环。

### 安装 Skill（按你的 Agent 选择一行即可）

将 `skills/wxclaw-chat` 软链接（推荐，随 `git pull` 自动更新）或复制到对应 Agent 的全局 Skill 目录：

```bash
# 假设本仓库位于 ~/dev/projects/wxclaw（请按实际路径替换）
WXCLAW_SKILL="$PWD/skills/wxclaw-chat"

# Antigravity (AGY)
mkdir -p ~/.gemini/config/skills && ln -sfn "$WXCLAW_SKILL" ~/.gemini/config/skills/wxclaw-chat

# Claude Code
mkdir -p ~/.claude/skills && ln -sfn "$WXCLAW_SKILL" ~/.claude/skills/wxclaw-chat

# Codex
mkdir -p ~/.codex/skills && ln -sfn "$WXCLAW_SKILL" ~/.codex/skills/wxclaw-chat

# OMP
mkdir -p ~/.omp/agent/skills && ln -sfn "$WXCLAW_SKILL" ~/.omp/agent/skills/wxclaw-chat

# 通用 Agent Skills 标准目录（Cursor / OpenCode / 多工具共享）
mkdir -p ~/.agents/skills && ln -sfn "$WXCLAW_SKILL" ~/.agents/skills/wxclaw-chat
```

### 使用方式

1. 确保 `wxclaw daemon` 已运行且至少绑定了一个微信账号（`wxclaw status`）。
2. 在任意新开的 Agent 对话中直接说一句：
   - *“用 `wxclaw-chat` skill 接入微信，cursor 用 `claude-dev`，开始听我微信指令”*
   - 或直接触发 `/wxclaw-chat`
3. Agent 会自动启动后台 `wxclaw_watch.py --account main --cursor <agent-id> --from-now --print-ack-cmd` 进入反应式待机；你在微信发消息/图片/PDF 时，Agent 会瞬间唤醒、先 `ack` 再秒回“收到”，完成后直接把结果与文件发回原微信会话。

> **多 Agent 并发提示**：每个 Agent 使用各自的 `--cursor <agent-id>`（互不冲突），并默认仅响应绑定机主账号（`owner-only`）的入站消息，防止陌生消息误触发。

---

## 多 Agent 集成示例 / Multi-Agent Recipes

### 1. Claude Code / Codex / Antigravity 轮询收件箱并回复

给每个 Agent 分配独立的 `--cursor <agent_name>` 和 `--agent <agent_name>`，互不干扰：

```bash
# 1) Agent 拉取自己尚未处理的微信消息（含已解密的本地附件路径）
wxclaw inbox --cursor claude-code --unread --json

# 2) 处理完成后回复文本 + 结果文件
wxclaw send \
  --agent claude-code \
  --to "<peer_id>" \
  --text "代码审计已完成，共发现 2 处潜在问题，详见报告。" \
  --file /path/to/audit-report.pdf \
  --json

# 3) 推进该 Agent 自己的游标（不影响 codex / antigravity 等其他 Agent）
wxclaw ack --cursor claude-code --up-to <last_seq_or_msg_id> --json
```

### 2. Cron / Shell 脚本通过管道推送日报

```bash
# 从 stdin 读取长文本，自动限流等待并附带图表
./generate-daily-summary.sh | wxclaw send \
  --account work \
  --agent daily-cron \
  --stdin \
  --file ./charts/metrics.png \
  --wait \
  --json
```

### 3. 事件驱动 Bot（实时 NDJSON 流）

```bash
# 实时监听指定账号（自动补推上次未读），交给任意脚本处理
wxclaw watch --account main --cursor triage-bot --jsonl | while IFS= read -r line; do
  seq=$(echo "$line" | jq -r '.seq')
  peer=$(echo "$line" | jq -r '.peer_id')
  text=$(echo "$line" | jq -r '.text')

  echo "Received #$seq from $peer: $text"
  # ...触发你的 Agent 工作流...
  wxclaw ack --account main --cursor triage-bot --up-to "$seq" >/dev/null
done
```

---

## 工程保障 / Engineering Guarantees

| 维度 | 实现细节 |
| --- | --- |
| **无损 `uint64` 消息 ID** | 内置词法级 JSON 扫描器（[`src/protocol/json.ts`](./src/protocol/json.ts)），在 `JSON.parse` 之前精准为 `message_id` / `msg_id` / `svr_id` 的整数字面量加引号（且绝不改写字符串值内部文本），彻底杜绝 JS IEEE-754 超过 53 位精度丢失。 |
| **彻底的多账号隔离** | `peers` 表以 `(account_alias, peer_id)` 为复合主键隔离 `context_token` 与 24h 活跃窗口；`messages` 表以 `(account_alias, server_msg_id)` 去重；`get_updates_buf`、限流器、熔断器、以及入站附件目录（`~/.local/state/wxclaw/inbox/<account>/YYYY-MM-DD/<msg_id>/`）均按账号完全隔离。 |
| **官方 4 步加密 CDN 管道** | 严格遵循 iLink C2C CDN 协议：计算明文 MD5 与 PKCS#7 填充后密文长度 → `POST /ilink/bot/getuploadurl` → 随机 16 字节密钥 AES-128-ECB 加密上传 → 提取 `x-encrypted-param` 随 `sendmessage` 发送。入站自动流式限额下载、兼容 3 种线缆密钥编码解密、魔数识别 MIME、防路径穿越清洗文件名并记录 SHA-256。 |
| **串行出站与防封护栏** | 每个账号独立 FIFO 互斥队列（[`src/daemon/rate-limiter.ts`](./src/daemon/rate-limiter.ts)），默认 `5 条 / 5 分钟` 滑动窗口 + `2s` 最小间隔，出站前预检 24h `context_token` 活跃状态，避免无效请求。 |
| **静默风控熔断器** | 若上游 `sendmessage` 返回 `ret=0` 但缺失有效 `message_id`，判定为疑似静默风控丢包，**零自动重试**，立即持久化该账号的 `risk_control_tripped` 熔断状态并拦截后续发送（不影响其他绑定账号），等待人工冷却后执行 `wxclaw circuit-reset` 恢复。遇到会话过期（`errcode=-14`）自动暂停该账号轮询，不空转刷接口。 |
| **本地凭据与文件安全** | 状态目录强制 `0700`；`accounts.json` 通过临时文件 + `rename` 原子写入并锁定 `0600`；Unix Socket 与下载的入站附件均强制 `0600`；SQLite `raw_json` 落盘前自动擦除 `context_token` / `aes_key` / CDN 参数，日志与 `status` 输出自动脱敏。 |

---

## 环境变量配置 / Configuration

默认状态目录遵循 XDG 规范：`$WXCLAW_STATE_DIR` > `$XDG_STATE_HOME/wxclaw` > `~/.local/state/wxclaw`。

<details>
<summary>点击展开全部可调环境变量</summary>

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `WXCLAW_STATE_DIR` | `~/.local/state/wxclaw` | 状态目录（存放 `accounts.json`、`wxclaw.sqlite`、`daemon.sock`、`inbox/`） |
| `WXCLAW_AGENT` | `cli` | 未显式传 `--agent` 时的默认发送方标识 |
| `WXCLAW_RATE_LIMIT_MAX` | `5` | 单账号滑动窗口最大出站消息数 |
| `WXCLAW_RATE_LIMIT_URGENT_RESERVE` | `1` | 滑动窗口中为 `urgent` 优先级保留的槽位数（需 `< WXCLAW_RATE_LIMIT_MAX`） |
| `WXCLAW_RATE_LIMIT_WINDOW_MS` | `300000` (5m) | 滑动限流时间窗口（毫秒） |
| `WXCLAW_MIN_SEND_INTERVAL_MS` | `2000` (2s) | 单账号连续发送最小间隔（毫秒） |
| `WXCLAW_PUSH_HTTP_ENABLE` | `true` | 是否启用 Fast-Push HTTP 推送网关 |
| `WXCLAW_PUSH_HTTP_HOST` | `127.0.0.1` | Fast-Push 绑定地址列表（逗号分隔私网/回环/Tailscale IP，或 `auto` 自动探测本机 Tailscale IP；拒绝 `0.0.0.0` 和公网 IP） |
| `WXCLAW_PUSH_HTTP_PORT` | `18791` | Fast-Push HTTP 监听端口 |
| `WXCLAW_PUSH_HTTP_ALLOW_PUBLIC_BIND` | `false` | 是否允许绑定非私网地址（安全护栏，强烈不建议开启） |
| `WXCLAW_PUSH_TOKEN_DEFAULT_TTL_MS` | `600000` (10m) | 签发 Push Token 未指定 `--ttl` 时的默认有效期（毫秒） |
| `WXCLAW_PUSH_TOKEN_MAX_TTL_MS` | `86400000` (24h) | 签发 Push Token 允许的最大有效期（毫秒） |
| `WXCLAW_MAX_TEXT_CHUNK_CHARS` | `1800` | 单条文本最大字符数，超出自动分段发送 |
| `WXCLAW_WINDOW_MS` | `86400000` (24h) | `context_token` 活跃回复窗口时长（毫秒） |
| `WXCLAW_INBOUND_MAX_BYTES` | `104857600` (100MB) | 入站单个附件下载体积上限 |
| `WXCLAW_OUTBOUND_HARD_MAX_BYTES` | `104857600` (100MB) | 出站单个文件体积硬上限 |
| `WXCLAW_POLL_TIMEOUT_MS` | `35000` (35s) | `getupdates` 长轮询超时时间（毫秒） |
| `WXCLAW_API_BASE_URL` | `https://ilinkai.weixin.qq.com` | iLink API 基础地址 |
| `WXCLAW_CDN_BASE_URL` | `https://novac2c.cdn.weixin.qq.com/c2c` | C2C CDN 基础地址 |
| `WXCLAW_ROUTE_TAG` | *(空)* | 可选路由标签（`SKRouteTag`） |

</details>

---

## 常见问题 / FAQ

**Q: 为什么文件传输使用 AES-128-ECB 加密？**
> 这是腾讯微信 iLink C2C CDN 协议的硬性规范——只有按官方约定使用 AES-128-ECB + PKCS#7 填充并上传，微信客户端（iOS / Android / 桌面端）才能原生解密并直接预览图片、播放视频、展示文件卡片。每个文件都会生成全新的随机 128-bit 密钥，且全链路经由 HTTPS 传输。

**Q: 为什么发送时报错 `window_expired` 或 `no_context_token`？**
> 微信 ClawBot 协议要求出站消息必须携带用户最近一次发来消息时附带的 `context_token`，且仅在 **24 小时活跃窗口** 内有效。让用户在微信里给 Bot 任意发一条消息即可自动刷新窗口。可用 `wxclaw status` 查看各会话剩余有效秒数。

**Q: 执行 `wxclaw account remove <alias>` 会删除历史聊天记录和文件吗？**
> 不会。该命令仅停止该账号的轮询器并从 `accounts.json` 移除凭据，SQLite 中的历史消息和 `~/.local/state/wxclaw/inbox/<alias>/` 下已解密的文件均完整保留，依然可以通过 `wxclaw inbox --account <alias>` 查询。

**Q: 多个 Agent 同时并发调用 `wxclaw inbox` 和 `wxclaw send` 安全吗？**
> 安全。SQLite 运行在 WAL 模式并开启 `busy_timeout = 5000`；每个 Agent 通过 `--cursor <agent>` 持有独立游标；所有 `send` 请求经 Unix Socket 进入守护进程后，按账号在内存 FIFO 队列中严格串行执行并统一计数限流。

---

## 开发与测试 / Development

```bash
# 类型检查
bun run typecheck

# 运行单元与端到端集成测试（完全基于本地 mock server 与临时目录，不触碰真实状态目录）
bun test
```

---

## 免责声明与开源协议 / Disclaimer & License

- 本项目仅作为本地多 Agent 协作工具封装公开的微信 ClawBot（iLink 3.0）协议，与腾讯或微信官方无任何隶属关系。
- 请合理控制发送频率，遵守微信平台服务条款与使用规范，勿用于群发骚扰或违规自动化行为。
- 本项目基于 [Mozilla Public License 2.0 (MPL-2.0)](./LICENSE) 开源。
