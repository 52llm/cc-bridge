package core

import (
	"context"
	"crypto/subtle"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/52llm/cc-bridge/internal/cron"
	"github.com/52llm/cc-bridge/internal/harness"
	"github.com/52llm/cc-bridge/internal/types"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type mcpAuthCtxKey struct{}

type mcpCaller struct {
	isAdmin        bool
	defaultSession string
	defaultWS      string
}

// MCPServer exposes a standards-compliant local MCP Streamable HTTP endpoint
// (127.0.0.1:0/mcp) built on the official github.com/modelcontextprotocol/go-sdk.
type MCPServer struct {
	engine   *Engine
	handler  http.Handler
	server   *http.Server
	listener net.Listener
	url      string
}

func NewMCPServer(engine *Engine) *MCPServer {
	s := &MCPServer{engine: engine}
	streamHandler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		caller, ok := r.Context().Value(mcpAuthCtxKey{}).(mcpCaller)
		if !ok {
			return nil
		}
		return s.buildSDKServer(caller)
	}, &mcp.StreamableHTTPOptions{
		Logger:         slog.Default(),
		SessionTimeout: 30 * time.Minute,
	})

	mux := http.NewServeMux()
	mux.Handle("/mcp", s.authMiddleware(streamHandler))
	s.handler = mux
	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

func (s *MCPServer) Start() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen local mcp: %w", err)
	}
	s.listener = ln
	s.url = "http://" + ln.Addr().String() + "/mcp"
	go func() {
		if err := s.server.Serve(ln); err != nil && err != http.ErrServerClosed {
			slog.Warn("mcp bridge server error", "err", err)
		}
	}()
	slog.Info("mcp bridge listening", "url", s.url)
	return nil
}

func (s *MCPServer) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if s.server != nil {
		_ = s.server.Shutdown(ctx)
	}
	if s.listener != nil {
		_ = s.listener.Close()
	}
	return nil
}

func (s *MCPServer) EndpointFor(isAdmin bool, sessionKey, workspace string) *harness.MCPBridgeEndpoint {
	if s == nil || s.url == "" || s.engine == nil || s.engine.ipc == nil {
		return nil
	}
	return &harness.MCPBridgeEndpoint{
		URL:         s.url,
		BearerToken: s.engine.ipc.TokenFor(isAdmin),
		SessionKey:  sessionKey,
		Workspace:   workspace,
	}
}

func (s *MCPServer) authenticate(r *http.Request) (bool, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		return false, false
	}
	got := strings.TrimSpace(auth[len("bearer "):])
	if got == "" || s.engine == nil || s.engine.ipc == nil {
		return false, false
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.engine.ipc.adminToken)) == 1 {
		return true, true
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.engine.ipc.scopedToken)) == 1 {
		return false, true
	}
	return false, false
}

func (s *MCPServer) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isAdmin, ok := s.authenticate(r)
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized mcp bearer token")
			return
		}
		caller := mcpCaller{
			isAdmin:        isAdmin,
			defaultSession: strings.TrimSpace(r.Header.Get("X-CC-Bridge-Session-Key")),
			defaultWS:      strings.TrimSpace(r.Header.Get("X-CC-Bridge-Workspace")),
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), mcpAuthCtxKey{}, caller)))
	})
}

type sendMessageInput struct {
	Text       string `json:"text" jsonschema:"Markdown content to send"`
	Title      string `json:"title,omitempty" jsonschema:"Optional card title"`
	Template   string `json:"template,omitempty" jsonschema:"Header color: blue, green, orange, red, grey, wathet"`
	SessionKey string `json:"session_key,omitempty" jsonschema:"Optional target IM session key (defaults to current chat)"`
}

type sendMessageOutput struct {
	OK        bool   `json:"ok"`
	MessageID string `json:"message_id,omitempty"`
}

type sendFileInput struct {
	FilePath   string `json:"file_path,omitempty" jsonschema:"Absolute local path of file to upload"`
	ImagePath  string `json:"image_path,omitempty" jsonschema:"Absolute local path of image to upload"`
	SessionKey string `json:"session_key,omitempty" jsonschema:"Optional target IM session key (defaults to current chat)"`
}

type simpleOKOutput struct {
	OK bool `json:"ok"`
}

type cronListInput struct{}

type cronListOutput struct {
	OK   bool            `json:"ok"`
	Jobs []types.CronJob `json:"jobs"`
}

type cronAddInput struct {
	Name        string `json:"name" jsonschema:"Job name"`
	Expr        string `json:"expr,omitempty" jsonschema:"5-field cron expression (semicolon-separated for multiple slots)"`
	RunAt       string `json:"run_at,omitempty" jsonschema:"One-shot target time (e.g. 30m, 2h, 18:30, 2026-12-30 18:30, RFC3339)"`
	Kind        string `json:"kind,omitempty" jsonschema:"agent (default), remind (0-token text), or exec (admin shell)"`
	Prompt      string `json:"prompt,omitempty" jsonschema:"AI prompt (kind=agent) or reminder text (kind=remind)"`
	Command     string `json:"command,omitempty" jsonschema:"Shell command to execute (kind=exec, admin only)"`
	SessionMode string `json:"session_mode,omitempty" jsonschema:"stateless (default) or job (keep dedicated per-job session)"`
	MaxRuns     int    `json:"max_runs,omitempty" jsonschema:"Optional auto-disable after N runs"`
	ExpiresAt   string `json:"expires_at,omitempty" jsonschema:"Optional expiration time or duration"`
	SessionKey  string `json:"session_key,omitempty" jsonschema:"Optional target IM session key (defaults to current chat)"`
	Workspace   string `json:"workspace,omitempty" jsonschema:"Optional workspace name"`
}

type cronAddOutput struct {
	OK  bool          `json:"ok"`
	Job types.CronJob `json:"job"`
}

type cronDeleteInput struct {
	ID string `json:"id" jsonschema:"Cron job ID"`
}

func (s *MCPServer) buildSDKServer(sessionCaller mcpCaller) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "cc-bridge",
		Version: "2.0.0",
	}, nil)

	resolveCaller := func(ctx context.Context) mcpCaller {
		if c, ok := ctx.Value(mcpAuthCtxKey{}).(mcpCaller); ok {
			return c
		}
		return sessionCaller
	}

	resolveSession := func(c mcpCaller, explicit string) (string, error) {
		sk := strings.TrimSpace(explicit)
		if sk == "" {
			sk = c.defaultSession
		}
		if sk == "" {
			return "", fmt.Errorf("session_key is required")
		}
		if !c.isAdmin && !s.engine.IsSessionActive(sk) {
			return "", fmt.Errorf("scoped token cannot target inactive or foreign session %q", sk)
		}
		return sk, nil
	}

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "bridge_send_message",
		Description: "Send a Feishu markdown card message to the current (or target) IM chat session.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in sendMessageInput) (*mcp.CallToolResult, sendMessageOutput, error) {
		c := resolveCaller(ctx)
		sk, err := resolveSession(c, in.SessionKey)
		if err != nil {
			return nil, sendMessageOutput{}, err
		}
		if strings.TrimSpace(in.Text) == "" {
			return nil, sendMessageOutput{}, fmt.Errorf("text is required")
		}
		target := parseIMKeyToTarget(sk)
		if target.ChatID == "" {
			return nil, sendMessageOutput{}, fmt.Errorf("invalid session_key format")
		}
		sendCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		msgID, err := s.engine.platform.Send(sendCtx, target, types.OutboundMsg{
			Title:    valueOr(in.Title, s.engine.cfg.Bridge.BotTitle),
			Markdown: in.Text,
			Template: valueOr(in.Template, "blue"),
		})
		if err != nil {
			return nil, sendMessageOutput{}, fmt.Errorf("send failed: %w", err)
		}
		return nil, sendMessageOutput{OK: true, MessageID: msgID}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "bridge_send_file",
		Description: "Upload a local file or image to the current (or target) IM chat session.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in sendFileInput) (*mcp.CallToolResult, simpleOKOutput, error) {
		c := resolveCaller(ctx)
		sk, err := resolveSession(c, in.SessionKey)
		if err != nil {
			return nil, simpleOKOutput{}, err
		}
		fp := strings.TrimSpace(in.FilePath)
		ip := strings.TrimSpace(in.ImagePath)
		if fp == "" && ip == "" {
			return nil, simpleOKOutput{}, fmt.Errorf("file_path or image_path is required")
		}
		target := parseIMKeyToTarget(sk)
		if target.ChatID == "" {
			return nil, simpleOKOutput{}, fmt.Errorf("invalid session_key format")
		}
		upCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if ip != "" {
			abs, _ := filepath.Abs(ip)
			if err := s.engine.platform.Upload(upCtx, target, abs, true); err != nil {
				return nil, simpleOKOutput{}, fmt.Errorf("upload image failed: %w", err)
			}
		}
		if fp != "" {
			abs, _ := filepath.Abs(fp)
			if err := s.engine.platform.Upload(upCtx, target, abs, false); err != nil {
				return nil, simpleOKOutput{}, fmt.Errorf("upload file failed: %w", err)
			}
		}
		return nil, simpleOKOutput{OK: true}, nil
	})

	if s.engine != nil && s.engine.cronEnabled() {
		mcp.AddTool(srv, &mcp.Tool{
			Name:        "bridge_cron_list",
			Description: "List scheduled cron/one-shot jobs visible to the current session.",
		}, func(ctx context.Context, _ *mcp.CallToolRequest, _ cronListInput) (*mcp.CallToolResult, cronListOutput, error) {
			c := resolveCaller(ctx)
			jobs, err := s.engine.cron.svc.List(s.engine.cronIPCScope(c.isAdmin))
			if err != nil {
				return nil, cronListOutput{}, err
			}
			return nil, cronListOutput{OK: true, Jobs: jobs}, nil
		})

		mcp.AddTool(srv, &mcp.Tool{
			Name:        "bridge_cron_add",
			Description: "Create a recurring cron job or one-shot timer (kind: agent, remind, or exec).",
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in cronAddInput) (*mcp.CallToolResult, cronAddOutput, error) {
			c := resolveCaller(ctx)
			sk := strings.TrimSpace(in.SessionKey)
			if sk == "" {
				sk = c.defaultSession
			}
			ws := strings.TrimSpace(in.Workspace)
			if ws == "" {
				ws = c.defaultWS
			}
			job, err := s.engine.cron.svc.Add(s.engine.cronIPCScope(c.isAdmin), cron.AddRequest{
				Name:        in.Name,
				Expr:        in.Expr,
				RunAt:       in.RunAt,
				Kind:        in.Kind,
				Prompt:      in.Prompt,
				Command:     in.Command,
				SessionMode: in.SessionMode,
				Workspace:   ws,
				TargetIMKey: sk,
				MaxRuns:     in.MaxRuns,
				ExpiresAt:   in.ExpiresAt,
			})
			if err != nil {
				return nil, cronAddOutput{}, err
			}
			return nil, cronAddOutput{OK: true, Job: job}, nil
		})

		mcp.AddTool(srv, &mcp.Tool{
			Name:        "bridge_cron_delete",
			Description: "Delete a scheduled cron job by ID.",
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in cronDeleteInput) (*mcp.CallToolResult, simpleOKOutput, error) {
			c := resolveCaller(ctx)
			deleted, err := s.engine.cron.svc.Delete(s.engine.cronIPCScope(c.isAdmin), in.ID)
			if err != nil {
				return nil, simpleOKOutput{}, err
			}
			return nil, simpleOKOutput{OK: deleted}, nil
		})
	}

	return srv
}
