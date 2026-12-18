# cc-bridge

极简通用 IM–Harness 桥接守护进程（Go 单二进制，零 CGO）。

## 特性

- **薄桥接，重放权**：飞书官方 SDK 长连接 + Codex `app-server`（常驻池、真流式 delta、运行中 `turn/steer` 插话、`turn/interrupt` 优雅中断）与 Claude Code（`stream-json` + `--resume`），默认不人为硬切会话。
- **单二进制闭环**：`cc-bridge daemon`、`cc-bridge send`、`cc-bridge cron`、`cc-bridge doctor`。
- **流式 Card 2.0**：400ms 节流原地更新工具进度与正文，告别黑盒等待。
- **通用多角色 Profile**：支持个人白名单模式，也支持按用户划分角色，分别配置环境变量白名单、注入变量、锁定工作区、命令白名单、定时任务权限及外部卡片回调 Hook。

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

# 子进程反向发送文件/图片到当前聊天
cc-bridge send --session feishu:oc_xxx --file /tmp/report.csv --text "已导出明细"

# 子进程代建定时巡检任务
cc-bridge cron add --name "日报巡检" --expr "0 9 * * *" --ws main --prompt "检查昨日异常并汇总"
```
