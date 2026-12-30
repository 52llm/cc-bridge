package im

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

var emailPattern = regexp.MustCompile(`([A-Za-z0-9._%+\-]+)@([A-Za-z0-9.\-]+\.[A-Za-z]{2,})`)

// MaskEmails breaks raw email literals with a zero-width space so Feishu enterprise
// tenant moderation does not reject cards with 400 EMAIL_ADDRESS.
func MaskEmails(s string) string {
	if !strings.Contains(s, "@") {
		return s
	}
	return emailPattern.ReplaceAllString(s, "${1}\u200b@${2}")
}

func buildCardSummary(explicit, title, markdown string) string {
	if s := strings.TrimSpace(explicit); s != "" {
		return truncateSummary(s, 80)
	}
	for _, line := range strings.Split(markdown, "\n") {
		cleaned := strings.TrimSpace(strings.TrimLeft(line, "#>*`- "))
		if cleaned != "" && cleaned != "---" {
			return truncateSummary(cleaned, 80)
		}
	}
	if s := strings.TrimSpace(title); s != "" {
		return truncateSummary(s, 80)
	}
	return "消息"
}

func truncateSummary(s string, maxRunes int) string {
	s = strings.Join(strings.Fields(s), " ")
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	return string(r[:maxRunes]) + "…"
}

const (
	// Feishu Card 2.0 enforces a hard limit of 5 tables per card (ErrCode 11310)
	// and ~30KB total JSON payload size. Stay safely under both.
	feishuMaxTablesPerCard     = 4
	feishuMaxCardMarkdownBytes = 18000
	feishuMaxTextChunkBytes    = 4000
)

type mdBlock struct {
	text    string
	isTable bool
	isLead  bool // heading or short lead-in line that should stay attached to the following table
}

// countMarkdownTables counts GFM tables outside fenced code blocks.
func countMarkdownTables(markdown string) int {
	blocks := parseMarkdownBlocks(markdown)
	n := 0
	for _, b := range blocks {
		if b.isTable {
			n++
		}
	}
	return n
}

// splitFeishuMarkdown splits markdown into chunks that each fit within
// maxTables tables and maxBytes UTF-8 bytes, preserving fenced code blocks
// and keeping headings attached to the table that follows them.
func splitFeishuMarkdown(markdown string, maxTables, maxBytes int) []string {
	if maxTables <= 0 {
		maxTables = feishuMaxTablesPerCard
	}
	if maxBytes <= 0 {
		maxBytes = feishuMaxCardMarkdownBytes
	}
	trimmed := strings.TrimSpace(markdown)
	if trimmed == "" {
		return []string{""}
	}

	blocks := parseMarkdownBlocks(trimmed)
	totalTables := 0
	for _, b := range blocks {
		if b.isTable {
			totalTables++
		}
	}
	if totalTables <= maxTables && len(trimmed) <= maxBytes {
		return []string{trimmed}
	}

	// Ensure no individual block exceeds maxBytes before packing.
	expanded := make([]mdBlock, 0, len(blocks))
	for _, b := range blocks {
		if len(b.text) <= maxBytes {
			expanded = append(expanded, b)
			continue
		}
		if b.isTable {
			for _, part := range splitLargeTable(b.text, maxBytes) {
				expanded = append(expanded, mdBlock{text: part, isTable: true})
			}
		} else {
			for _, part := range splitTextByBytes(b.text, maxBytes) {
				expanded = append(expanded, mdBlock{text: part})
			}
		}
	}

	var (
		chunks    []string
		curBlocks []mdBlock
		curBytes  int
		curTables int
	)

	flush := func() {
		if len(curBlocks) == 0 {
			return
		}
		parts := make([]string, len(curBlocks))
		for i, b := range curBlocks {
			parts[i] = b.text
		}
		if s := strings.TrimSpace(strings.Join(parts, "\n\n")); s != "" {
			chunks = append(chunks, s)
		}
		curBlocks = nil
		curBytes = 0
		curTables = 0
	}

	for _, b := range expanded {
		addBytes := len(b.text)
		if len(curBlocks) > 0 {
			addBytes += 2 // "\n\n"
		}
		addTables := 0
		if b.isTable {
			addTables = 1
		}

		needSplit := len(curBlocks) > 0 &&
			(curBytes+addBytes > maxBytes || curTables+addTables > maxTables)

		if needSplit {
			// If splitting right before a table and the previous block is a
			// short heading/lead-in line, carry it into the next card.
			var carry []mdBlock
			if b.isTable && len(curBlocks) > 1 && curBlocks[len(curBlocks)-1].isLead {
				last := curBlocks[len(curBlocks)-1]
				if len(last.text)+2+len(b.text) <= maxBytes {
					carry = []mdBlock{last}
					curBlocks = curBlocks[:len(curBlocks)-1]
				}
			}
			flush()
			for _, cb := range carry {
				if len(curBlocks) > 0 {
					curBytes += 2
				}
				curBlocks = append(curBlocks, cb)
				curBytes += len(cb.text)
			}
		}

		if len(curBlocks) > 0 {
			curBytes += 2
		}
		curBlocks = append(curBlocks, b)
		curBytes += len(b.text)
		curTables += addTables
	}
	flush()

	if len(chunks) == 0 {
		return []string{trimmed}
	}
	return chunks
}

// degradeMarkdownTablesToCodeBlocks wraps every GFM table outside fenced code
// blocks in a plain code block so Feishu Card 2.0 will not count it toward the
// table component limit while keeping tabular data legible.
func degradeMarkdownTablesToCodeBlocks(markdown string) string {
	blocks := parseMarkdownBlocks(markdown)
	if len(blocks) == 0 {
		return markdown
	}
	changed := false
	parts := make([]string, len(blocks))
	for i, b := range blocks {
		if b.isTable {
			changed = true
			parts[i] = "```text\n" + b.text + "\n```"
		} else {
			parts[i] = b.text
		}
	}
	if !changed {
		return markdown
	}
	return strings.Join(parts, "\n\n")
}

func parseMarkdownBlocks(markdown string) []mdBlock {
	normalized := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")

	var (
		blocks []mdBlock
		buf    []string
	)
	flushBuf := func() {
		if len(buf) == 0 {
			return
		}
		text := strings.TrimSpace(strings.Join(buf, "\n"))
		buf = nil
		if text == "" {
			return
		}
		blocks = append(blocks, mdBlock{
			text:   text,
			isLead: isLeadBlock(text),
		})
	}

	i := 0
	for i < len(lines) {
		line := lines[i]
		trimmed := strings.TrimSpace(line)

		// Fenced code block (``` or ~~~).
		if fence, ok := fencePrefix(trimmed); ok {
			flushBuf()
			start := i
			i++
			for i < len(lines) {
				if isFenceClose(strings.TrimSpace(lines[i]), fence) {
					i++
					break
				}
				i++
			}
			blocks = append(blocks, mdBlock{
				text: strings.TrimRight(strings.Join(lines[start:i], "\n"), "\n"),
			})
			continue
		}

		// GFM table: header line with '|' followed by separator line.
		if i+1 < len(lines) && isTableHeaderLine(line) && isTableSeparatorLine(lines[i+1]) {
			flushBuf()
			start := i
			i += 2
			for i < len(lines) {
				cur := strings.TrimSpace(lines[i])
				if cur == "" || !strings.Contains(cur, "|") {
					break
				}
				if _, ok := fencePrefix(cur); ok {
					break
				}
				i++
			}
			blocks = append(blocks, mdBlock{
				text:    strings.TrimSpace(strings.Join(lines[start:i], "\n")),
				isTable: true,
			})
			continue
		}

		// Blank line ends current prose block.
		if trimmed == "" {
			flushBuf()
			i++
			continue
		}

		// Heading starts its own block so it can travel with a following table.
		if strings.HasPrefix(trimmed, "#") {
			flushBuf()
			blocks = append(blocks, mdBlock{
				text:   strings.TrimSpace(line),
				isLead: true,
			})
			i++
			continue
		}

		buf = append(buf, line)
		i++
	}
	flushBuf()
	return blocks
}

func isLeadBlock(text string) bool {
	if strings.Contains(text, "\n") || len(text) > 160 {
		return false
	}
	t := strings.TrimSpace(text)
	return strings.HasPrefix(t, "#") ||
		(strings.HasPrefix(t, "**") && strings.HasSuffix(t, "**")) ||
		strings.HasSuffix(t, "：") ||
		strings.HasSuffix(t, ":")
}

func fencePrefix(trimmed string) (byte, bool) {
	if strings.HasPrefix(trimmed, "```") {
		return '`', true
	}
	if strings.HasPrefix(trimmed, "~~~") {
		return '~', true
	}
	return 0, false
}

func isFenceClose(trimmed string, ch byte) bool {
	if len(trimmed) < 3 {
		return false
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] != ch {
			return false
		}
	}
	return true
}

func isTableHeaderLine(line string) bool {
	t := strings.TrimSpace(line)
	return t != "" && strings.Contains(t, "|")
}

func isTableSeparatorLine(line string) bool {
	t := strings.TrimSpace(line)
	if t == "" || !strings.Contains(t, "|") || !strings.Contains(t, "-") {
		return false
	}
	hasDash := false
	for _, r := range t {
		switch r {
		case '|', '-', ':', ' ', '\t':
			if r == '-' {
				hasDash = true
			}
		default:
			return false
		}
	}
	return hasDash
}

// splitLargeTable splits an oversized GFM table across multiple valid tables,
// repeating the header + separator lines in each part.
func splitLargeTable(table string, maxBytes int) []string {
	lines := strings.Split(table, "\n")
	if len(lines) <= 2 {
		return splitTextByBytes(table, maxBytes)
	}
	header := lines[0] + "\n" + lines[1]
	if len(header)+4 >= maxBytes {
		return splitTextByBytes(table, maxBytes)
	}

	var (
		parts []string
		cur   strings.Builder
	)
	cur.WriteString(header)
	hasRow := false

	for _, row := range lines[2:] {
		if hasRow && cur.Len()+1+len(row) > maxBytes {
			parts = append(parts, cur.String())
			cur.Reset()
			cur.WriteString(header)
			hasRow = false
		}
		cur.WriteByte('\n')
		cur.WriteString(row)
		hasRow = true
	}
	if hasRow {
		parts = append(parts, cur.String())
	}
	return parts
}

// splitTextByBytes splits text into UTF-8 safe chunks no larger than maxBytes,
// preferring newline boundaries.
func splitTextByBytes(text string, maxBytes int) []string {
	if maxBytes <= 0 || len(text) <= maxBytes {
		return []string{text}
	}
	var out []string
	rem := text
	for len(rem) > maxBytes {
		cut := maxBytes
		// Prefer splitting at a newline in the second half of the window.
		if nl := strings.LastIndexByte(rem[:cut], '\n'); nl > maxBytes/3 {
			cut = nl
		} else {
			// Back up to a valid UTF-8 rune boundary.
			for cut > 0 && !utf8.RuneStart(rem[cut]) {
				cut--
			}
			if cut == 0 {
				_, size := utf8.DecodeRuneInString(rem)
				cut = size
			}
		}
		chunk := strings.TrimRight(rem[:cut], "\n")
		if chunk != "" {
			out = append(out, chunk)
		}
		rem = strings.TrimLeft(rem[cut:], "\n")
	}
	if rem != "" {
		out = append(out, rem)
	}
	if len(out) == 0 {
		return []string{text}
	}
	return out
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func formatPartTitle(title string, idx, total int) string {
	if total <= 1 {
		return title
	}
	if strings.TrimSpace(title) == "" {
		return fmt.Sprintf("(%d/%d)", idx+1, total)
	}
	return fmt.Sprintf("%s (%d/%d)", title, idx+1, total)
}
