package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/types"
)

// cronBridge is the thin optional adapter connecting the cron trigger plugin
// to Engine's unified execution pipeline and slash/IPC entry points.
type cronBridge struct {
	svc *cron.Service
}

func (e *Engine) initCron() {
	if e.store == nil || !e.cfg.Cron.IsEnabled() {
		return
	}
	resolveWS := func(name string) (string, bool) {
		ws, ok := e.cfg.Workspaces[name]
		if !ok {
			return "", false
		}
		return ws.Agent, true
	}
	grace := time.Duration(e.cfg.Cron.MisfireGraceSec) * time.Second
	svc := cron.NewServiceWithGrace(e.store, e.cfg.Bridge.DefaultWorkspace, resolveWS, e.executeCronTrigger, grace)
	e.cron = &cronBridge{svc: svc}
}

func (e *Engine) cronEnabled() bool {
	return e.cron != nil && e.cron.svc != nil
}

func (e *Engine) startCron() error {
	if !e.cronEnabled() {
		return nil
	}
	return e.cron.svc.Start()
}

func (e *Engine) stopCron() {
	if e.cronEnabled() {
		e.cron.svc.Stop()
	}
}

func (e *Engine) cronIPCScope(isAdmin bool) cron.Scope {
	return cron.Scope{
		IsAdmin:           isAdmin,
		ActiveSessionFunc: e.ActiveSessionSender,
		IsAdminUserFunc:   e.cfg.IsBridgeAdmin,
	}
}

func (e *Engine) cronSlashScope(senderID, imKey string, isAdmin bool) cron.Scope {
	return cron.Scope{
		IsAdmin:         isAdmin,
		SenderID:        senderID,
		SessionKey:      imKey,
		IsAdminUserFunc: e.cfg.IsBridgeAdmin,
	}
}

// executeCronTrigger dispatches scheduled jobs by kind:
//   - "remind": 0-token direct IM card delivery
//   - "exec":   0-token shell command in workspace (silent when exit 0 & empty stdout)
//   - "agent":  unified Engine.ExecuteStateless (stateless or dedicated per-job session)
func (e *Engine) executeCronTrigger(ctx context.Context, job types.CronJob) (string, string, error) {
	switch job.Kind {
	case types.CronKindRemind:
		return e.executeRemindJob(ctx, job)
	case types.CronKindExec:
		return e.executeShellJob(ctx, job)
	default:
		return e.executeAgentCronJob(ctx, job)
	}
}

func (e *Engine) executeRemindJob(ctx context.Context, job types.CronJob) (string, string, error) {
	target := parseIMKeyToTarget(job.TargetIMKey)
	if target.ChatID == "" {
		return "", "", fmt.Errorf("invalid target_im_key %q", job.TargetIMKey)
	}
	sendCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	msgID, err := e.platform.Send(sendCtx, target, types.OutboundMsg{
		Title:    "⏰ " + job.Name,
		Markdown: job.Prompt,
		Template: "blue",
	})
	if err != nil {
		return "", "", err
	}
	slog.Info("cron remind delivered", "job_id", job.ID, "name", job.Name, "im_key", job.TargetIMKey)
	return job.Prompt, msgID, nil
}

func (e *Engine) executeShellJob(ctx context.Context, job types.CronJob) (string, string, error) {
	ws, exists := e.cfg.Workspaces[job.Workspace]
	if !exists {
		return "", "", fmt.Errorf("workspace %q not found", job.Workspace)
	}
	target := parseIMKeyToTarget(job.TargetIMKey)
	if target.ChatID == "" {
		return "", "", fmt.Errorf("invalid target_im_key %q", job.TargetIMKey)
	}

	e.sem <- struct{}{}
	defer func() { <-e.sem }()

	timeout := time.Duration(e.cfg.Bridge.MaxTimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	senderID := strings.TrimSpace(job.OwnerID)
	if senderID == "" {
		senderID = "cron:" + job.ID
	}
	env := harness.BuildEnv(map[string]string{
		"CC_BRIDGE_SOCK":        e.cfg.SocketPath(),
		"CC_BRIDGE_TOKEN":       e.ipc.TokenFor(true),
		"CC_BRIDGE_SENDER_ID":   senderID,
		"CC_BRIDGE_CHAT_ID":     target.ChatID,
		"CC_BRIDGE_CHAT_TYPE":   "cron",
		"CC_BRIDGE_SESSION_KEY": job.TargetIMKey,
		"CC_BRIDGE_WORKSPACE":   ws.Name,
		"CC_BRIDGE_TRIGGER":     "cron",
		"CC_BRIDGE_CRON_JOB_ID": job.ID,
	})

	cmd := harness.NewCommand(env, ws.Path, "sh", "-c", job.Command)
	var outBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf

	started := time.Now()
	if err := cmd.Start(); err != nil {
		return "", "", fmt.Errorf("start shell cron: %w", err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var runErr error
	select {
	case runErr = <-waitCh:
	case <-runCtx.Done():
		harness.KillProcessGroup(cmd)
		<-waitCh
		runErr = runCtx.Err()
	}

	output := strings.TrimSpace(outBuf.String())
	dur := time.Since(started)

	if runErr == nil && (output == "" || cron.IsSilentOutput(output)) {
		slog.Info("cron exec finished silently", "job_id", job.ID, "name", job.Name, "dur_ms", dur.Milliseconds())
		return "", "", nil
	}

	body := truncate(output, 12000)
	template := "blue"
	if runErr != nil {
		template = "red"
		if body != "" {
			body = fmt.Sprintf("⚠️ 命令执行失败：`%v`\n\n```\n%s\n```", runErr, body)
		} else {
			body = fmt.Sprintf("⚠️ 命令执行失败：`%v`", runErr)
		}
	}
	body += fmt.Sprintf("\n\n---\n*`exec` · %.1fs*", dur.Seconds())

	sendCtx, sendCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer sendCancel()
	msgID, sendErr := e.platform.Send(sendCtx, target, types.OutboundMsg{
		Title:    "⏰ " + job.Name,
		Markdown: body,
		Template: template,
	})
	if runErr != nil {
		return body, msgID, runErr
	}
	if sendErr != nil {
		return body, "", sendErr
	}
	slog.Info("cron exec delivered", "job_id", job.ID, "name", job.Name, "dur_ms", dur.Milliseconds())
	return output, msgID, nil
}

func (e *Engine) executeAgentCronJob(ctx context.Context, job types.CronJob) (string, string, error) {
	senderID := strings.TrimSpace(job.OwnerID)
	if senderID == "" {
		senderID = "cron:" + job.ID
	}
	isAdmin := len(e.cfg.IM.Feishu.AdminUsers) == 0 || (job.OwnerID != "" && e.cfg.IsBridgeAdmin(job.OwnerID))

	prompt := fmt.Sprintf(
		"[定时任务: %s]\n当前会话键 `--session %s`（工作区 `%s`）。如需回传文件或图片，可执行 `cc-bridge send --session %s --file <path>` 或 `--image <path>`。若本任务属于条件告警/巡检且当前无需向用户发送任何消息，请仅回复 `NO_ALERT`（不要附带其他文字），网关将静默跳过发送。\n\n%s",
		job.Name, job.TargetIMKey, job.Workspace, job.TargetIMKey, job.Prompt,
	)

	keepSession := job.SessionMode == types.CronSessionJob
	extSID := ""
	if keepSession {
		extSID = job.ExternalSID
	}

	res, err := e.ExecuteStateless(ctx, StatelessTurnReq{
		RunKey:      "cron:" + job.ID,
		Trigger:     "cron",
		Workspace:   job.Workspace,
		Agent:       job.Agent,
		SenderID:    senderID,
		IsAdmin:     isAdmin,
		TargetIMKey: job.TargetIMKey,
		Title:       "⏰ " + job.Name,
		Prompt:      prompt,
		ContextMeta: "cron_job=" + job.ID,
		ExternalSID: extSID,
		KeepSession: keepSession,
		ExtraEnv: map[string]string{
			"CC_BRIDGE_TRIGGER":     "cron",
			"CC_BRIDGE_CRON_JOB_ID": job.ID,
		},
		SuppressFinal: cron.IsSilentOutput,
	})
	if err != nil {
		return "", "", err
	}
	if keepSession && res.Err == nil && res.SessionID != "" && res.SessionID != job.ExternalSID && e.store != nil {
		_ = e.store.UpdateCronJobExternalSID(job.ID, res.SessionID)
	}
	retErr := res.Err
	if retErr == nil {
		retErr = res.DeliveryErr
	}
	return res.FinalText, res.SentMsgID, retErr
}

func (e *Engine) handleCronSlash(args []string, senderID, imKey string, target types.Target, isAdmin bool, wsName, wsAgent string) {
	if !e.cronEnabled() {
		e.replySimple(target, e.cfg.Bridge.BotTitle, "定时任务插件已在配置中禁用（`[cron] enabled = false`）。", "grey")
		return
	}
	scope := e.cronSlashScope(senderID, imKey, isAdmin)

	if len(args) == 0 || strings.EqualFold(args[0], "list") {
		jobs, err := e.cron.svc.List(scope)
		if err != nil || len(jobs) == 0 {
			e.replySimple(target, "定时任务", "当前没有已配置的定时任务。\n\n示例：\n- 周期 AI：`/cron add 日报巡检 | 0 9 * * * | 检查昨日异常并汇总`\n- 一次性提醒：`/cron remind 喝水 | @30m | 起来活动一下`", "grey")
			return
		}
		var sb strings.Builder
		for _, j := range jobs {
			st := "🟢"
			if !j.Enabled {
				st = "⏸"
			}
			schedDesc := j.Expr
			if j.ScheduleType == types.CronScheduleOnce {
				disp := j.RunAt
				if t, err := time.Parse(time.RFC3339, j.RunAt); err == nil {
					disp = t.Local().Format("01-02 15:04")
				}
				schedDesc = "once@" + disp
			}
			var meta []string
			meta = append(meta, "kind="+valueOr(j.Kind, types.CronKindAgent))
			if j.Kind == types.CronKindAgent || j.Kind == "" {
				meta = append(meta, "agent="+j.Agent)
				if j.SessionMode == types.CronSessionJob {
					meta = append(meta, "session=job")
				}
			}
			if j.MaxRuns > 0 {
				meta = append(meta, fmt.Sprintf("runs=%d/%d", j.RunCount, j.MaxRuns))
			} else if j.RunCount > 0 {
				meta = append(meta, fmt.Sprintf("runs=%d", j.RunCount))
			}
			if j.ExpiresAt != "" {
				expDisp := j.ExpiresAt
				if t, err := time.Parse(time.RFC3339, j.ExpiresAt); err == nil {
					expDisp = t.Local().Format("01-02 15:04")
				}
				meta = append(meta, "截止 "+expDisp)
			}
			fmt.Fprintf(&sb, "%s `%s` **%s** (`%s`, %s)\n  - 上次运行：%s (%s)\n",
				st, j.ID, j.Name, schedDesc, strings.Join(meta, ", "), valueOr(j.LastRunAt, "从未"), valueOr(j.LastStatus, "-"))
		}
		e.replySimple(target, "定时任务列表", sb.String(), "blue")
		return
	}

	sub := strings.ToLower(args[0])
	switch sub {
	case "del", "delete":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron del <id>`", "orange")
			return
		}
		ok, err := e.cron.svc.Delete(scope, args[1])
		if err != nil {
			e.replyCronErr(target, args[1], err)
			return
		}
		if ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已删除定时任务 `%s`。", args[1]), "green")
		} else {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到定时任务 `%s`。", args[1]), "orange")
		}
	case "pause", "resume":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron "+sub+" <id>`", "orange")
			return
		}
		en := sub == "resume"
		ok, err := e.cron.svc.SetEnabled(scope, args[1], en)
		if err != nil {
			e.replyCronErr(target, args[1], err)
			return
		}
		if ok {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("定时任务 `%s` 已%s。", args[1], map[bool]string{true: "恢复", false: "暂停"}[en]), "green")
		} else {
			e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到定时任务 `%s`。", args[1]), "orange")
		}
	case "run":
		if len(args) < 2 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron run <id>`", "orange")
			return
		}
		if err := e.cron.svc.RunNow(context.Background(), scope, args[1]); err != nil {
			e.replyCronErr(target, args[1], err)
			return
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("已手动触发定时任务 `%s`，结果将在完成后推送。", args[1]), "green")
	case "add", "remind", "exec":
		raw := strings.TrimSpace(strings.Join(args[1:], " "))
		parts := strings.SplitN(raw, "|", 3)
		if len(parts) < 3 {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "用法：`/cron "+sub+" 名称 | 0 9 * * * 或 @2h/@18:30 | 内容`", "orange")
			return
		}
		name := strings.TrimSpace(parts[0])
		schedRaw := strings.TrimSpace(parts[1])
		body := strings.TrimSpace(parts[2])

		req := cron.AddRequest{
			Name:        name,
			Timezone:    "Asia/Shanghai",
			Workspace:   wsName,
			Agent:       wsAgent,
			OwnerID:     senderID,
			TargetIMKey: imKey,
		}
		switch sub {
		case "remind":
			req.Kind = types.CronKindRemind
			req.Prompt = body
		case "exec":
			req.Kind = types.CronKindExec
			req.Command = body
		default:
			req.Kind = types.CronKindAgent
			req.Prompt = body
		}
		if strings.HasPrefix(schedRaw, "@") {
			req.ScheduleType = types.CronScheduleOnce
			req.RunAt = strings.TrimSpace(strings.TrimPrefix(schedRaw, "@"))
		} else {
			req.ScheduleType = types.CronScheduleCron
			req.Expr = schedRaw
		}

		job, err := e.cron.svc.Add(scope, req)
		if err != nil {
			e.replySimple(target, e.cfg.Bridge.BotTitle, "创建失败："+err.Error(), "red")
			return
		}
		when := job.Expr
		if job.ScheduleType == types.CronScheduleOnce {
			when = "once@" + job.RunAt
		}
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("✅ 已创建定时任务 `%s`（**%s**，`%s`，kind=`%s`）。", job.ID, job.Name, when, job.Kind), "green")
	default:
		e.replySimple(target, e.cfg.Bridge.BotTitle, "支持子命令：`list`、`add`、`remind`、`exec`、`del`、`pause`、`resume`、`run`", "orange")
	}
}

func (e *Engine) replyCronErr(target types.Target, id string, err error) {
	if errors.Is(err, cron.ErrNotFound) || errors.Is(err, cron.ErrForbidden) {
		e.replySimple(target, e.cfg.Bridge.BotTitle, fmt.Sprintf("未找到或无权操作定时任务 `%s`。", id), "orange")
		return
	}
	e.replySimple(target, e.cfg.Bridge.BotTitle, "操作失败："+err.Error(), "red")
}
