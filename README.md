# cc-bridge

极简通用 IM–Harness 桥接守护进程（Go 单二进制，零 CGO）。

## 特性

- **薄桥接，重放权**：飞书官方 SDK 长连接 + Codex `app-server`（常驻单例、真流式 delta、运行中 `turn/steer` 插话、`turn/interrupt` 优雅中断）与 Claude Code（`stream-json` + `--resume`），直接复用本机标准 `~/.codex/` 与 `~/.claude/` 配置。
- **单二进制闭环**：`cc-bridge daemon`、`cc-bridge send`、`cc-bridge cron`、`cc-bridge status`、`cc-bridge turns`、`cc-bridge doctor`。
- **结构化运行轨迹与回调审计**：无论是否开启流式/工具展示，SQLite 自动记录每轮对话与定时任务的耗时、token、工具调用序列与状态，以及交互卡片回调审计，支持 `cc-bridge turns --json` 只读导出。
- **流式或纯终稿 Card 2.0**：支持 400ms 节流流式更新工具进度，也可设 `stream = false` / `show_tools = false` 仅发送最终回复。
- **纯桥接边界，业务权限自治**：桥接层只管谁能对话（`allowed_users`）与谁能改桥接运行态（`admin_users`），并在每轮调用与卡片回调中客观透传飞书验签身份（`CC_BRIDGE_SENDER_ID`、`CC_BRIDGE_CHAT_ID`、`CC_BRIDGE_CHAT_TYPE`、`CC_BRIDGE_MSG_ID`、`CC_BRIDGE_SESSION_KEY`、`CC_BRIDGE_WORKSPACE`），业务侧按需自行鉴权（无论是简单超管还是细粒度动态台账）。

## 构建

```bash
# 本机构建
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o cc-bridge ./cmd/cc-bridge

# 交叉编译 Linux ARM64
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o cc-bridge-linux-arm64 ./cmd/cc-bridge
```

## 用法

```bash
# 复制示例配置并按需修改
cp config.example.toml ~/.cc-bridge/config.toml

# 启动守护进程
cc-bridge daemon --config ~/.cc-bridge/config.toml

# 环境体检与双引擎 Skill 同步
cc-bridge doctor --config ~/.cc-bridge/config.toml --check-ws --sync-skills
cc-bridge status --config ~/.cc-bridge/config.toml --json

# 只读导出近期结构化对话/定时任务轨迹（含耗时、token、工具调用与状态）
cc-bridge turns --config ~/.cc-bridge/config.toml --since 7d --limit 50 --json

# 子进程反向发送文件/图片到当前聊天
cc-bridge send --session feishu:oc_xxx --file /tmp/report.csv --text "已导出明细"

# 子进程代建定时巡检任务（支持分号分隔多时段；条件告警任务若仅回复 NO_ALERT 则静默跳过发送）
cc-bridge cron add --name "日报巡检" --expr "0 10 * * *; 30 14 * * *" --ws main --prompt "检查异常，无异常回复 NO_ALERT"
```
