package harness

import (
	"context"
	"os"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

type fakeACPAgent struct {
	conn       *acp.AgentSideConnection
	gotHTTPMCP bool
}

var _ acp.Agent = (*fakeACPAgent)(nil)

func (a *fakeACPAgent) Initialize(_ context.Context, _ acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		AgentCapabilities: acp.AgentCapabilities{
			McpCapabilities: acp.McpCapabilities{Http: true},
		},
	}, nil
}

func (a *fakeACPAgent) Authenticate(_ context.Context, _ acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}

func (a *fakeACPAgent) Logout(_ context.Context, _ acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}

func (a *fakeACPAgent) Cancel(_ context.Context, _ acp.CancelNotification) error { return nil }

func (a *fakeACPAgent) CloseSession(_ context.Context, _ acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

func (a *fakeACPAgent) DeleteSession(_ context.Context, _ acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}

func (a *fakeACPAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *fakeACPAgent) NewSession(_ context.Context, params acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	for _, s := range params.McpServers {
		if s.Http != nil && s.Http.Name == "cc_bridge" && s.Http.Url != "" {
			a.gotHTTPMCP = true
		}
	}
	return acp.NewSessionResponse{SessionId: "acp_sess_1"}, nil
}

func (a *fakeACPAgent) ResumeSession(_ context.Context, _ acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, nil
}

func (a *fakeACPAgent) SetSessionConfigOption(_ context.Context, _ acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	return acp.SetSessionConfigOptionResponse{}, nil
}

func (a *fakeACPAgent) SetSessionMode(_ context.Context, _ acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, nil
}

func (a *fakeACPAgent) Prompt(ctx context.Context, params acp.PromptRequest) (acp.PromptResponse, error) {
	permResp, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
		SessionId: params.SessionId,
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "tc_1",
			Title:      acp.PatchSet("Run shell"),
		},
		Options: []acp.PermissionOption{
			{OptionId: "opt_allow", Kind: acp.PermissionOptionKindAllowOnce, Name: "Allow"},
			{OptionId: "opt_deny", Kind: acp.PermissionOptionKindRejectOnce, Name: "Deny"},
		},
	})
	if err != nil {
		return acp.PromptResponse{}, err
	}
	approved := permResp.Outcome.Selected != nil && permResp.Outcome.Selected.OptionId == "opt_allow"

	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: params.SessionId,
		Update:    acp.StartToolCall("tc_1", "Run shell"),
	})
	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: params.SessionId,
		Update:    acp.UpdateToolCall("tc_1", acp.WithUpdateTitle("Run shell"), acp.WithUpdateStatus(acp.ToolCallStatusCompleted)),
	})

	reply := "denied"
	if approved && a.gotHTTPMCP {
		reply = "acp sdk approved + mcp ok"
	}
	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: params.SessionId,
		Update:    acp.UpdateAgentMessageText(reply),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func TestHelperACPServer(t *testing.T) {
	if os.Getenv("CC_BRIDGE_ACP_HELPER") != "1" {
		return
	}
	agent := &fakeACPAgent{}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	agent.conn = conn
	<-conn.Done()
	os.Exit(0)
}

func TestACPRunnerOfficialSDKEndToEndWithApprovalAndMCP(t *testing.T) {
	r := NewACPRunner(config.ACPConfig{
		Name:    "qoder",
		Command: []string{os.Args[0], "-test.run=^TestHelperACPServer$"},
		Env:     map[string]string{"CC_BRIDGE_ACP_HELPER": "1"},
	}, nil)
	defer r.Close()

	if !r.Capabilities().Approval || !r.Capabilities().Resume {
		t.Fatalf("unexpected acp capabilities: %+v", r.Capabilities())
	}

	var gotApprovalReq ApprovalRequest
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	handle, err := r.StartTurn(ctx, TurnReq{
		Prompt:  "check repo",
		WorkDir: t.TempDir(),
		Mode:    types.ModeWorkspace,
		MCPBridge: &MCPBridgeEndpoint{
			URL:         "http://127.0.0.1:9999/mcp",
			BearerToken: "tok",
		},
		OnApproval: func(_ context.Context, req ApprovalRequest) (ApprovalDecision, error) {
			gotApprovalReq = req
			return ApprovalDecision{Allow: true}, nil
		},
	})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}

	var doneEv *types.Event
	var sawToolStart, sawToolDone bool
	for ev := range handle.Events {
		if ev.Kind == types.EventTool && ev.ToolState == "start" {
			sawToolStart = true
		}
		if ev.Kind == types.EventTool && ev.ToolState == "done" {
			sawToolDone = true
		}
		if ev.Kind == types.EventDone {
			evCopy := ev
			doneEv = &evCopy
		}
		if ev.Kind == types.EventError {
			t.Fatalf("unexpected error event: %v", ev.Err)
		}
	}
	if gotApprovalReq.ToolName != "Run shell" {
		t.Fatalf("expected approval request for Run shell, got %+v", gotApprovalReq)
	}
	if !sawToolStart || !sawToolDone || doneEv == nil || doneEv.SessionID != "acp_sess_1" || doneEv.Text != "acp sdk approved + mcp ok" {
		t.Fatalf("unexpected acp turn outcome: start=%v done=%v ev=%+v", sawToolStart, sawToolDone, doneEv)
	}
}
