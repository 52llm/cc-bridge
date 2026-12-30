package im

import (
	"strings"
	"sync"
	"time"

	"github.com/52llm/cc-bridge/internal/types"
)

type inboundBatch struct {
	messages   []types.InboundMsg
	stagingImg bool
	timer      *time.Timer
	seq        uint64
}

// inboundCoalescer buffers rapid consecutive text bursts and stages standalone
// image messages briefly so the user's follow-up caption arrives in the same turn.
// Recalled messages are dropped before dispatch.
type inboundCoalescer struct {
	coalesceWindow time.Duration
	imageStageWait time.Duration
	deliver        MessageHandler

	mu       sync.Mutex
	batches  map[string]*inboundBatch
	recalled map[string]struct{}
	recallQ  []string
	stopped  bool
}

func newInboundCoalescer(coalesceWindow, imageStageWait time.Duration, deliver MessageHandler) *inboundCoalescer {
	return &inboundCoalescer{
		coalesceWindow: coalesceWindow,
		imageStageWait: imageStageWait,
		deliver:        deliver,
		batches:        make(map[string]*inboundBatch),
		recalled:       make(map[string]struct{}, 256),
		recallQ:        make([]string, 0, 256),
	}
}

func (c *inboundCoalescer) Stop() {
	c.mu.Lock()
	c.stopped = true
	for k, b := range c.batches {
		if b.timer != nil {
			b.timer.Stop()
		}
		delete(c.batches, k)
	}
	c.mu.Unlock()
}

func (c *inboundCoalescer) MarkRecalled(msgID string) {
	msgID = strings.TrimSpace(msgID)
	if msgID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.recalled[msgID]; exists {
		return
	}
	c.recalled[msgID] = struct{}{}
	c.recallQ = append(c.recallQ, msgID)
	if len(c.recallQ) > 1000 {
		old := c.recallQ[0]
		c.recallQ = c.recallQ[1:]
		delete(c.recalled, old)
	}
}

func (c *inboundCoalescer) isRecalledLocked(msgID string) bool {
	if msgID == "" {
		return false
	}
	_, ok := c.recalled[msgID]
	return ok
}

func batchKey(msg types.InboundMsg) string {
	return msg.ChatID + "|" + msg.ThreadID + "|" + msg.SenderID
}

func isStandaloneImage(msg types.InboundMsg) bool {
	if strings.TrimSpace(msg.Text) != "" || len(msg.Attachments) == 0 {
		return false
	}
	for _, a := range msg.Attachments {
		if !a.IsImage {
			return false
		}
	}
	return true
}

func hasNonImageAttachment(msg types.InboundMsg) bool {
	for _, a := range msg.Attachments {
		if !a.IsImage {
			return true
		}
	}
	return false
}

func (c *inboundCoalescer) Submit(msg types.InboundMsg) {
	if c == nil || c.deliver == nil {
		return
	}
	key := batchKey(msg)

	c.mu.Lock()
	if c.stopped || c.isRecalledLocked(msg.MessageID) {
		c.mu.Unlock()
		return
	}

	// Commands, quoted replies, and file attachments bypass delay so control
	// operations and quote-steers stay immediate. Flush any staged batch first.
	bypass := strings.HasPrefix(strings.TrimSpace(msg.Text), "/") ||
		msg.ParentID != "" ||
		hasNonImageAttachment(msg)
	if bypass {
		existing := c.popBatchLocked(key)
		c.mu.Unlock()
		if existing != nil {
			c.dispatchBatch(existing)
		}
		c.dispatchSingle(msg)
		return
	}

	// Pure image staging: wait for caption up to imageStageWait.
	if isStandaloneImage(msg) {
		if c.imageStageWait <= 0 && c.coalesceWindow <= 0 {
			c.mu.Unlock()
			c.dispatchSingle(msg)
			return
		}
		wait := c.imageStageWait
		if wait <= 0 {
			wait = c.coalesceWindow
		}
		b := c.batches[key]
		if b == nil {
			b = &inboundBatch{stagingImg: true}
			c.batches[key] = b
		}
		b.messages = append(b.messages, msg)
		b.seq++
		seq := b.seq
		if b.timer != nil {
			b.timer.Stop()
		}
		b.timer = time.AfterFunc(wait, func() { c.flushIfSeq(key, seq) })
		c.mu.Unlock()
		return
	}

	// Normal text / text+image message.
	b := c.batches[key]
	if c.coalesceWindow <= 0 {
		if b != nil {
			// Merge into previously staged image(s) and dispatch immediately.
			b.messages = append(b.messages, msg)
			popped := c.popBatchLocked(key)
			c.mu.Unlock()
			c.dispatchBatch(popped)
			return
		}
		c.mu.Unlock()
		c.dispatchSingle(msg)
		return
	}

	if b == nil {
		b = &inboundBatch{}
		c.batches[key] = b
	}
	b.stagingImg = false
	b.messages = append(b.messages, msg)
	b.seq++
	seq := b.seq
	if b.timer != nil {
		b.timer.Stop()
	}
	b.timer = time.AfterFunc(c.coalesceWindow, func() { c.flushIfSeq(key, seq) })
	c.mu.Unlock()
}

func (c *inboundCoalescer) popBatchLocked(key string) *inboundBatch {
	b := c.batches[key]
	if b == nil {
		return nil
	}
	if b.timer != nil {
		b.timer.Stop()
	}
	delete(c.batches, key)
	return b
}

func (c *inboundCoalescer) flushIfSeq(key string, seq uint64) {
	c.mu.Lock()
	b := c.batches[key]
	if c.stopped || b == nil || b.seq != seq {
		c.mu.Unlock()
		return
	}
	delete(c.batches, key)
	c.mu.Unlock()
	c.dispatchBatch(b)
}

func (c *inboundCoalescer) dispatchSingle(msg types.InboundMsg) {
	c.mu.Lock()
	recalled := c.isRecalledLocked(msg.MessageID)
	c.mu.Unlock()
	if recalled {
		return
	}
	go c.deliver(msg)
}

func (c *inboundCoalescer) dispatchBatch(b *inboundBatch) {
	if b == nil || len(b.messages) == 0 {
		return
	}
	c.mu.Lock()
	kept := make([]types.InboundMsg, 0, len(b.messages))
	for _, m := range b.messages {
		if !c.isRecalledLocked(m.MessageID) {
			kept = append(kept, m)
		}
	}
	c.mu.Unlock()

	if len(kept) == 0 {
		return
	}
	merged := kept[0]
	var texts []string
	if t := strings.TrimSpace(merged.Text); t != "" {
		texts = append(texts, t)
	}
	atts := make([]types.Attachment, 0, len(merged.Attachments))
	atts = append(atts, merged.Attachments...)

	for _, next := range kept[1:] {
		if t := strings.TrimSpace(next.Text); t != "" {
			texts = append(texts, t)
		}
		if len(next.Attachments) > 0 {
			atts = append(atts, next.Attachments...)
		}
		if next.Mentioned {
			merged.Mentioned = true
		}
		// Keep latest message ID as ReplyTo target when merging image + caption.
		if merged.Text == "" && strings.TrimSpace(next.Text) != "" {
			merged.MessageID = next.MessageID
		}
	}
	merged.Text = strings.Join(texts, "\n")
	merged.Attachments = atts
	go c.deliver(merged)
}
