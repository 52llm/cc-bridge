package im

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/52llm/cc-bridge/internal/config"
	"github.com/52llm/cc-bridge/internal/types"
)

func makeTable(idx int) string {
	return fmt.Sprintf("### Section %d\n\n| Name | Value |\n|---|---:|\n| item-%d-a | 10 |\n| item-%d-b | 20 |", idx, idx, idx)
}

func TestSplitFeishuMarkdownTables(t *testing.T) {
	// 4 tables stay in a single card.
	var four []string
	for i := 1; i <= 4; i++ {
		four = append(four, makeTable(i))
	}
	chunks := splitFeishuMarkdown(strings.Join(four, "\n\n"), 4, 18000)
	if len(chunks) != 1 {
		t.Fatalf("expected 1 chunk for 4 tables, got %d", len(chunks))
	}

	// 10 tables split into 3 cards (4 + 4 + 2), headings stay attached to their tables.
	var ten []string
	for i := 1; i <= 10; i++ {
		ten = append(ten, makeTable(i))
	}
	chunks = splitFeishuMarkdown(strings.Join(ten, "\n\n"), 4, 18000)
	if len(chunks) != 3 {
		t.Fatalf("expected 3 chunks for 10 tables, got %d", len(chunks))
	}
	for i, c := range chunks {
		if n := countMarkdownTables(c); n > 4 {
			t.Fatalf("chunk %d has %d tables (>4)", i, n)
		}
	}
	if !strings.Contains(chunks[1], "### Section 5") || strings.Contains(chunks[0], "### Section 5") {
		t.Fatalf("expected heading '### Section 5' to travel with table 5 into chunk 2:\nchunk0=%s\nchunk1=%s", chunks[0], chunks[1])
	}
	if !strings.Contains(chunks[2], "### Section 9") || !strings.Contains(chunks[2], "item-10-b") {
		t.Fatalf("expected final chunk to contain sections 9 and 10:\n%s", chunks[2])
	}
}

func TestCountMarkdownTablesIgnoresFencedCode(t *testing.T) {
	md := strings.Join([]string{
		"```markdown",
		"| Fake | Table |",
		"|---|---|",
		"| 1 | 2 |",
		"```",
		"",
		"| Real | Table |",
		"|---|---|",
		"| a | b |",
	}, "\n")
	if got := countMarkdownTables(md); got != 1 {
		t.Fatalf("expected 1 real table, got %d", got)
	}
}

func TestSplitFeishuMarkdownLargeMultibyteAndTable(t *testing.T) {
	// Multibyte prose exceeding maxBytes must split cleanly on valid UTF-8 boundaries.
	prose := strings.Repeat("中文测试内容段落，用于验证多字节切分不会截断字符。\n", 40)
	chunks := splitFeishuMarkdown(prose, 4, 300)
	if len(chunks) < 4 {
		t.Fatalf("expected multiple chunks for large multibyte text, got %d", len(chunks))
	}
	for i, c := range chunks {
		if !utf8.ValidString(c) {
			t.Fatalf("chunk %d is not valid UTF-8", i)
		}
		if len(c) > 300 {
			t.Fatalf("chunk %d exceeds 300 bytes: %d", i, len(c))
		}
	}

	// Single oversized table splits into valid sub-tables with repeated headers.
	var rows []string
	rows = append(rows, "| Key | Description |", "|---|---|")
	for i := 0; i < 30; i++ {
		rows = append(rows, fmt.Sprintf("| row-%02d | %s |", i, strings.Repeat("x", 30)))
	}
	tableChunks := splitFeishuMarkdown(strings.Join(rows, "\n"), 4, 350)
	if len(tableChunks) < 3 {
		t.Fatalf("expected oversized table to split into multiple chunks, got %d", len(tableChunks))
	}
	for i, c := range tableChunks {
		if !strings.HasPrefix(c, "| Key | Description |\n|---|---|") {
			t.Fatalf("table chunk %d missing repeated header: %q", i, c)
		}
		if len(c) > 350 {
			t.Fatalf("table chunk %d exceeds 350 bytes: %d", i, len(c))
		}
	}
}

func TestFeishuSendSplitsMultiTableCard(t *testing.T) {
	type call struct {
		msgType string
		content string
	}
	var calls []call
	fp := &FeishuPlatform{
		sendPayloadFn: func(_ context.Context, _ types.Target, msgType, content string) (string, error) {
			calls = append(calls, call{msgType: msgType, content: content})
			return fmt.Sprintf("om_%d", len(calls)), nil
		},
	}

	var ten []string
	for i := 1; i <= 10; i++ {
		ten = append(ten, makeTable(i))
	}
	id, err := fp.Send(context.Background(), types.Target{ChatID: "oc_test", ReplyToID: "om_src"}, types.OutboundMsg{
		Title:    "Assistant",
		Markdown: strings.Join(ten, "\n\n"),
		Template: "blue",
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if id != "om_1" {
		t.Fatalf("expected first msg ID om_1, got %q", id)
	}
	if len(calls) != 3 {
		t.Fatalf("expected 3 split cards, got %d", len(calls))
	}
	for i, c := range calls {
		if c.msgType != larkim.MsgTypeInteractive {
			t.Fatalf("call %d expected interactive, got %s", i, c.msgType)
		}
		wantTitle := fmt.Sprintf("Assistant (%d/3)", i+1)
		if !strings.Contains(c.content, wantTitle) {
			t.Fatalf("call %d expected title %q in payload: %s", i, wantTitle, c.content)
		}
	}
}

func TestFeishuSendFallbackDegradesTablesThenPlainText(t *testing.T) {
	// Case 1: Card fails once with table error, succeeds after degrading tables to code blocks.
	var payloads []string
	fp := &FeishuPlatform{
		sendPayloadFn: func(_ context.Context, _ types.Target, msgType, content string) (string, error) {
			payloads = append(payloads, msgType+":"+content)
			if len(payloads) == 1 {
				return "", errors.New("feishu reply interactive failed code=230099 msg=card table number over limit")
			}
			return "om_degraded", nil
		},
	}
	id, err := fp.Send(context.Background(), types.Target{ChatID: "oc_test"}, types.OutboundMsg{
		Title:    "Bot",
		Markdown: makeTable(1),
	})
	if err != nil {
		t.Fatalf("expected degraded card fallback to succeed, got err: %v", err)
	}
	if id != "om_degraded" || len(payloads) != 2 {
		t.Fatalf("expected 2 attempts and om_degraded, got id=%q attempts=%d", id, len(payloads))
	}
	if !strings.Contains(payloads[1], "```text") {
		t.Fatalf("expected second attempt to wrap table in code block, got %s", payloads[1])
	}

	// Case 2: Both card and degraded card fail, succeeds via plain text fallback.
	var textCalls []string
	fp2 := &FeishuPlatform{
		sendPayloadFn: func(_ context.Context, _ types.Target, msgType, content string) (string, error) {
			if msgType == larkim.MsgTypeInteractive {
				return "", errors.New("feishu create interactive failed code=230099")
			}
			var body map[string]string
			if err := json.Unmarshal([]byte(content), &body); err != nil {
				t.Fatalf("invalid text json: %v", err)
			}
			textCalls = append(textCalls, body["text"])
			return "om_text", nil
		},
	}
	id2, err := fp2.Send(context.Background(), types.Target{ChatID: "oc_test"}, types.OutboundMsg{
		Title:    "Bot",
		Markdown: makeTable(1),
	})
	if err != nil {
		t.Fatalf("expected plain text fallback to succeed, got err: %v", err)
	}
	if id2 != "om_text" || len(textCalls) != 1 || !strings.Contains(textCalls[0], "【Bot】") {
		t.Fatalf("unexpected plain text fallback result: id=%q calls=%v", id2, textCalls)
	}

	// Case 3: Everything fails -> returns error.
	fp3 := &FeishuPlatform{
		sendPayloadFn: func(_ context.Context, _ types.Target, _, _ string) (string, error) {
			return "", errors.New("network unreachable")
		},
	}
	if _, err := fp3.Send(context.Background(), types.Target{ChatID: "oc_test"}, types.OutboundMsg{
		Title:    "Bot",
		Markdown: "hello",
	}); err == nil {
		t.Fatalf("expected error when both card and plain text fallback fail")
	}
}

func TestFeishuUpdateDegradesTablesOnFailure(t *testing.T) {
	var attempts []string
	fp := &FeishuPlatform{
		patchCardFn: func(_ context.Context, _ string, content string) error {
			attempts = append(attempts, content)
			if len(attempts) == 1 {
				return errors.New("feishu patch card failed code=230099")
			}
			return nil
		},
	}
	err := fp.Update(context.Background(), "om_1", types.OutboundMsg{
		Title:    "Bot",
		Markdown: makeTable(1),
	})
	if err != nil {
		t.Fatalf("expected degraded patch to succeed, got %v", err)
	}
	if len(attempts) != 2 || !strings.Contains(attempts[1], "```text") {
		t.Fatalf("expected 2 patch attempts with degraded table, got %d", len(attempts))
	}
}

func TestFeishuBotMentionMatchingAndStrip(t *testing.T) {
	strp := func(s string) *string { return &s }
	botID := "ou_bot_self"

	mBot := &larkim.MentionEvent{
		Key:  strp("@_user_1"),
		Name: strp("Assistant"),
		Id:   &larkim.UserId{OpenId: strp(botID)},
	}
	mOther := &larkim.MentionEvent{
		Key:  strp("@_user_2"),
		Name: strp("Alice"),
		Id:   &larkim.UserId{OpenId: strp("ou_colleague")},
	}
	mAll := &larkim.MentionEvent{
		Key:  strp("@_all"),
		Name: strp("所有人"),
		Id:   nil,
	}

	// Only another user mentioned -> must NOT trigger bot.
	if isBotMentioned([]*larkim.MentionEvent{mOther}, botID) {
		t.Fatalf("mentioning another user must not trigger bot")
	}
	// @all -> must NOT trigger bot.
	if isBotMentioned([]*larkim.MentionEvent{mAll}, botID) {
		t.Fatalf("@all must not trigger bot")
	}
	// Empty botOpenID -> fail closed.
	if isBotMentioned([]*larkim.MentionEvent{mBot}, "") {
		t.Fatalf("empty botOpenID must not match")
	}
	// Bot explicitly mentioned -> triggers, strips bot placeholder, preserves @Alice.
	both := []*larkim.MentionEvent{mBot, mOther}
	if !isBotMentioned(both, botID) {
		t.Fatalf("expected bot mention to match")
	}
	got := stripBotMentions("@_user_1 请帮我看下 @_user_2 的任务", both, botID)
	if got != "请帮我看下 @Alice 的任务" {
		t.Fatalf("unexpected stripped text: %q", got)
	}
}

func TestFeishuShouldIgnoreByMention(t *testing.T) {
	boolp := func(v bool) *bool { return &v }

	// Default (nil) -> require @bot in group chats, always allow p2p.
	defPlat := &FeishuPlatform{cfg: config.FeishuConfig{}}
	if !defPlat.shouldIgnoreByMention("group", false) {
		t.Fatalf("default config must ignore unmentioned group message")
	}
	if defPlat.shouldIgnoreByMention("group", true) {
		t.Fatalf("default config must allow @bot group message")
	}
	if defPlat.shouldIgnoreByMention("p2p", false) {
		t.Fatalf("default config must always allow p2p message")
	}

	// Explicit false -> allow all group messages even without @bot.
	openPlat := &FeishuPlatform{cfg: config.FeishuConfig{RequireMentionInGroup: boolp(false)}}
	if openPlat.shouldIgnoreByMention("group", false) {
		t.Fatalf("require_mention_in_group=false must allow unmentioned group message")
	}
	if openPlat.shouldIgnoreByMention("group", true) {
		t.Fatalf("require_mention_in_group=false must allow mentioned group message")
	}

	// Explicit true -> ignore unmentioned group messages.
	strictPlat := &FeishuPlatform{cfg: config.FeishuConfig{RequireMentionInGroup: boolp(true)}}
	if !strictPlat.shouldIgnoreByMention("group", false) {
		t.Fatalf("require_mention_in_group=true must ignore unmentioned group message")
	}
}

func TestParseInteractiveCardAndSentCallback(t *testing.T) {
	// Case 1: Feishu im.v1.message.get degraded Card 2.0 payload with title + upgrade placeholder.
	degraded := `{"title":"Daily Alert (-54%)","elements":[[{"tag":"img","image_key":"img_1"},{"tag":"text","text":"请升级至最新版本客户端，以查看内容"},{"tag":"text","text":""}]]}`
	txt, _ := parseFeishuContent("interactive", degraded)
	if txt != "Daily Alert (-54%)" {
		t.Fatalf("expected title without placeholder, got %q", txt)
	}

	// Case 2: Full Card 2.0 payload extracts header title + markdown body.
	card := BuildMarkdownCard("Summary", "Line A\n\nLine B", "blue")
	title, body := ExtractCardText(card)
	if title != "Summary" || !strings.Contains(body, "Line A") || !strings.Contains(body, "Line B") {
		t.Fatalf("unexpected extracted card text: title=%q body=%q", title, body)
	}

	// Case 3: SetOnSent fires for each split card part and RawCard.
	var recorded []string
	fp := &FeishuPlatform{
		sendPayloadFn: func(_ context.Context, _ types.Target, _ string, _ string) (string, error) {
			return fmt.Sprintf("om_part_%d", len(recorded)+1), nil
		},
	}
	fp.SetOnSent(func(msgID string, _ types.Target, msg types.OutboundMsg) {
		recorded = append(recorded, msgID+":"+msg.Title)
	})
	var six []string
	for i := 1; i <= 6; i++ {
		six = append(six, makeTable(i))
	}
	if _, err := fp.Send(context.Background(), types.Target{ChatID: "oc_1"}, types.OutboundMsg{
		Title:    "Report",
		Markdown: strings.Join(six, "\n\n"),
	}); err != nil {
		t.Fatalf("send split cards: %v", err)
	}
	if len(recorded) != 2 || recorded[0] != "om_part_1:Report (1/2)" || recorded[1] != "om_part_2:Report (2/2)" {
		t.Fatalf("unexpected SetOnSent records: %v", recorded)
	}
}
