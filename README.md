# cc-bridge

极简通用 **IM–Harness 桥接 + Cron 定时触发**守护进程（Go 单二进制，零 CGO）。

## 定位与特性

- **薄桥接，重放权**：飞书官方 SDK 长连接 + **Codex `app-server`**（常驻单例、真流式 delta、显式引用 `turn/steer` 插话、`turn/interrupt` 中断）+ **Claude Code**（常驻双向 `stream-json` + `stdio` 审批）+ **通用 ACP Runner**（按需接入 Qoder 等支持 Agent Client Protocol 的 Harness）。直接复用本机原生配置，绝不修改供应商账号与数据。
- **Cron 2.0（可插拔，SQLite 持久化）**：支持 `[cron] enabled = true/false` 开关、`once`（`--at 18:30` / `--in 2h`）与 `cron`（支持 `;` 多时段）双调度模式、`remind`（0 Token 文本提醒）/ `exec`（0 Token Shell 巡检）/ `agent`（支持 `stateless` 与 `job` 级持久会话 + `NO_ALERT` 静默）三类任务，以及 `misfire_grace_sec` 宽限补跑。
- **飞书 Card 2.0 体验**：原生 `streaming_mode`、聊天列表 `summary`、运行中一键「停止」按钮、≥3 工具自动折叠、≤4 表格自动拆卡与失败降级、邮箱脱敏（规避企业租户 `400 EMAIL_ADDRESS` 审核拦截）、出站卡片原文缓存以支持引用追问、连续消息防抖合并、裸图片暂存等配文、撤回消息过滤。
- **本地 MCP Streamable HTTP 工具面 + 交互审批卡**：Daemon 内置 `127.0.0.1` 轻量 MCP 工具面（`bridge_send_message` / `bridge_send_file` / `bridge_cron_*`）内存投影给当前 Turn；可选开启 `interactive_approval = true` 在飞书弹出「允许 / 拒绝」审批卡；同时完整保留外部 `[hooks] card_action_command` 透传。
- **单二进制闭环**：`cc-bridge daemon`、`cc-bridge send`、`cc-bridge cron`、`cc-bridge status`、`cc-bridge service`（macOS `launchd` / Linux `systemd --user`）。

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

# 前台运行或安装为系统常驻服务
cc-bridge daemon --config ~/.cc-bridge/config.toml
cc-bridge service install --config ~/.cc-bridge/config.toml && cc-bridge service start

# 查看运行状态
cc-bridge status --config ~/.cc-bridge/config.toml --json

# 子进程反向发送消息/卡片/文件/图片到当前聊天
cc-bridge send --session feishu:oc_xxx --file /tmp/report.csv --text "已导出明细"

# Cron 2.0 示例
cc-bridge cron add --name "喝水提醒" --in 30m --kind remind --prompt "站起来活动一下"
cc-bridge cron add --name "磁盘检查" --expr "0 * * * *" --kind exec --cmd "df -h | awk '\$5+0>85'"
cc-bridge cron add --name "日报巡检" --expr "0 10 * * *; 30 14 * * *" --ws main --session-mode job --prompt "检查异常，无异常回复 NO_ALERT"
```
