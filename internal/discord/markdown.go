package discord

import (
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	compactTableMaxWidth = 56
	discordDividerLine   = "────────────"
)

var (
	atxHeadingRe    = regexp.MustCompile(`^\s{0,3}(#{1,6})\s+(.+?)(?:\s+#+)?\s*$`)
	setextHeadingRe = regexp.MustCompile(`^\s{0,3}(=+|-+)\s*$`)
	horizRuleRe     = regexp.MustCompile(`^\s{0,3}(?:-(?:\s*-){2,}|\*(?:\s*\*){2,}|_(?:\s*_){2,})\s*$`)
	taskListRe      = regexp.MustCompile(`^(\s*(?:[-*+]|\d+[.)])\s+)\[([ xX])\](\s+)(.*)$`)
	footnoteDefRe   = regexp.MustCompile(`^\s{0,3}\[\^([^\]]+)\]:\s*(.*)$`)
	footnoteRefRe   = regexp.MustCompile(`\[\^([^\]]+)\]`)
	brTagRe         = regexp.MustCompile(`(?i)<br\s*/?>`)
	detailsTagRe    = regexp.MustCompile(`(?i)</?details\s*>`)
	summaryTagRe    = regexp.MustCompile(`(?i)<summary\s*>(.*?)</summary\s*>`)
	tableSepCellRe  = regexp.MustCompile(`^:?-+:?$`)
	inlineStyleRe   = regexp.MustCompile(`\*\*([^*]+)\*\*|__([^_]+)__|~~([^~]+)~~|\*([^*]+)\*|_([^_]+)_`)
)

type fenceState struct {
	active bool
	char   rune
	length int
	header string // normalized opening fence line (using backticks for Discord)
}

func (f fenceState) closeMarker() string {
	n := f.length
	if n < 3 {
		n = 3
	}
	return strings.Repeat("`", n)
}

// FormatDiscordMarkdown converts standard Markdown into Discord-compatible Markdown.
func FormatDiscordMarkdown(text string) string {
	return FormatDiscordMarkdownWithWorkspace(text, "")
}

// FormatDiscordMarkdownWithWorkspace converts standard Markdown into Discord-compatible Markdown,
// shortening file:// links inside workspacePath to workspace-relative paths.
func FormatDiscordMarkdownWithWorkspace(text, workspacePath string) string {
	if text == "" {
		return ""
	}
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")

	var out []string
	var fence fenceState

	for i := 0; i < len(lines); i++ {
		line := lines[i]

		if fence.active {
			if isClosingFence(line, fence.char, fence.length) {
				out = append(out, fence.closeMarker())
				fence = fenceState{}
			} else {
				out = append(out, line)
			}
			continue
		}

		if opened, ok := parseOpeningFence(line); ok {
			fence = opened
			out = append(out, fence.header)
			continue
		}

		// 1. GFM Table: header + separator + 0..N rows
		if i+1 < len(lines) {
			if headerCells, sepOK := parseTableStart(line, lines[i+1]); sepOK {
				var bodyRows [][]string
				j := i + 2
				for j < len(lines) {
					rowLine := lines[j]
					if !isTableBodyLine(rowLine) {
						break
					}
					bodyRows = append(bodyRows, splitTableRow(rowLine))
					j++
				}
				rendered := renderMarkdownTable(headerCells, bodyRows, workspacePath)
				out = append(out, rendered...)
				i = j - 1
				continue
			}
		}

		// 2. Setext heading (Title\n=== or Title\n---)
		if i+1 < len(lines) && isSetextTitleCandidate(line) {
			if m := setextHeadingRe.FindStringSubmatch(lines[i+1]); len(m) == 2 && len(m[1]) >= 2 {
				prefix := "## "
				if strings.HasPrefix(m[1], "=") {
					prefix = "# "
				}
				out = append(out, prefix+formatInlineMarkdown(strings.TrimSpace(line), workspacePath, false))
				i++
				continue
			}
		}

		// 3. Horizontal rule (---, ***, ___)
		if horizRuleRe.MatchString(line) {
			out = append(out, discordDividerLine)
			continue
		}

		// 4. ATX Headings (#..######)
		if m := atxHeadingRe.FindStringSubmatch(line); len(m) == 3 {
			hashes := m[1]
			title := formatInlineMarkdown(strings.TrimSpace(m[2]), workspacePath, false)
			if len(hashes) >= 4 {
				out = append(out, "**"+title+"**")
			} else {
				out = append(out, hashes+" "+title)
			}
			continue
		}

		// 5. Footnote definition ([^id]: text -> -# [id] text)
		if m := footnoteDefRe.FindStringSubmatch(line); len(m) == 3 {
			note := formatInlineMarkdown(strings.TrimSpace(m[2]), workspacePath, false)
			out = append(out, "-# ["+m[1]+"] "+note)
			continue
		}

		// 6. Task list checkbox (- [ ] / - [x])
		if m := taskListRe.FindStringSubmatch(line); len(m) == 5 {
			box := "☐"
			if strings.EqualFold(m[2], "x") {
				box = "☑"
			}
			body := formatInlineMarkdown(m[4], workspacePath, false)
			out = append(out, m[1]+box+m[3]+body)
			continue
		}

		// 7. Regular line (inline links, images, <br>, footnote refs)
		out = append(out, formatInlineMarkdown(line, workspacePath, false))
	}

	return strings.Join(out, "\n")
}

func parseOpeningFence(line string) (fenceState, bool) {
	trimmed := trimLeadingUpTo(line, 3)
	if len(trimmed) < 3 {
		return fenceState{}, false
	}
	ch := rune(trimmed[0])
	if ch != '`' && ch != '~' {
		return fenceState{}, false
	}
	count := 0
	for _, r := range trimmed {
		if r == ch {
			count++
		} else {
			break
		}
	}
	if count < 3 {
		return fenceState{}, false
	}
	info := strings.TrimSpace(trimmed[count:])
	if ch == '`' && strings.ContainsRune(info, '`') {
		return fenceState{}, false
	}
	// Discord only parses backtick fences, so normalize ~~~ to ```
	header := strings.Repeat("`", count)
	if info != "" {
		header += info
	}
	return fenceState{
		active: true,
		char:   ch,
		length: count,
		header: header,
	}, true
}

func isClosingFence(line string, ch rune, minLen int) bool {
	trimmed := trimLeadingUpTo(line, 3)
	if len(trimmed) < minLen {
		return false
	}
	count := 0
	for _, r := range trimmed {
		if r == ch {
			count++
		} else {
			break
		}
	}
	if count < minLen {
		return false
	}
	return strings.TrimSpace(trimmed[count:]) == ""
}

func trimLeadingUpTo(s string, maxSpaces int) string {
	i := 0
	for i < len(s) && i < maxSpaces && s[i] == ' ' {
		i++
	}
	return s[i:]
}

func isSetextTitleCandidate(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return false
	}
	if strings.HasPrefix(trimmed, "#") ||
		strings.HasPrefix(trimmed, ">") ||
		strings.HasPrefix(trimmed, "```") ||
		strings.HasPrefix(trimmed, "~~~") {
		return false
	}
	if horizRuleRe.MatchString(line) {
		return false
	}
	return true
}

func parseTableStart(headerLine, sepLine string) ([]string, bool) {
	if !containsUnquotedPipe(headerLine) || !strings.Contains(sepLine, "|") {
		return nil, false
	}
	sepCells := splitTableRow(sepLine)
	if len(sepCells) == 0 {
		return nil, false
	}
	for _, cell := range sepCells {
		c := strings.TrimSpace(cell)
		if !tableSepCellRe.MatchString(c) {
			return nil, false
		}
	}
	headerCells := splitTableRow(headerLine)
	if len(headerCells) == 0 || len(headerCells) != len(sepCells) {
		return nil, false
	}
	return headerCells, true
}

func isTableBodyLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return false
	}
	if strings.HasPrefix(trimmed, "#") ||
		strings.HasPrefix(trimmed, ">") ||
		strings.HasPrefix(trimmed, "```") ||
		strings.HasPrefix(trimmed, "~~~") ||
		horizRuleRe.MatchString(line) {
		return false
	}
	return containsUnquotedPipe(line)
}

func containsUnquotedPipe(line string) bool {
	inCode := false
	tickLen := 0
	for i := 0; i < len(line); i++ {
		if line[i] == '\\' && i+1 < len(line) {
			i++
			continue
		}
		if line[i] == '`' {
			run := 1
			for i+run < len(line) && line[i+run] == '`' {
				run++
			}
			if !inCode {
				inCode = true
				tickLen = run
			} else if run == tickLen {
				inCode = false
				tickLen = 0
			}
			i += run - 1
			continue
		}
		if !inCode && line[i] == '|' {
			return true
		}
	}
	return false
}

func splitTableRow(line string) []string {
	s := strings.TrimSpace(line)
	if strings.HasPrefix(s, "|") {
		s = s[1:]
	}
	if strings.HasSuffix(s, "|") && !hasOddTrailingBackslashes(s[:len(s)-1]) {
		s = s[:len(s)-1]
	}

	var cells []string
	var cur strings.Builder
	inCode := false
	tickLen := 0
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\\' && i+1 < len(s) {
			next := s[i+1]
			if next == '|' {
				cur.WriteByte('|')
			} else {
				cur.WriteByte(ch)
				cur.WriteByte(next)
			}
			i++
			continue
		}
		if ch == '`' {
			run := 1
			for i+run < len(s) && s[i+run] == '`' {
				run++
			}
			if !inCode {
				inCode = true
				tickLen = run
			} else if run == tickLen {
				inCode = false
				tickLen = 0
			}
			cur.WriteString(s[i : i+run])
			i += run - 1
			continue
		}
		if !inCode && ch == '|' {
			cells = append(cells, strings.TrimSpace(cur.String()))
			cur.Reset()
			continue
		}
		cur.WriteByte(ch)
	}
	cells = append(cells, strings.TrimSpace(cur.String()))
	return cells
}

func hasOddTrailingBackslashes(s string) bool {
	n := 0
	for i := len(s) - 1; i >= 0 && s[i] == '\\'; i-- {
		n++
	}
	return n%2 == 1
}

func renderMarkdownTable(headers []string, rows [][]string, workspacePath string) []string {
	cols := len(headers)
	normHeaders := make([]string, cols)
	for c := 0; c < cols; c++ {
		normHeaders[c] = formatInlineMarkdown(headers[c], workspacePath, true)
	}

	normRows := make([][]string, len(rows))
	hasMultiLine := false
	for r, row := range rows {
		nr := make([]string, cols)
		for c := 0; c < cols; c++ {
			raw := ""
			if c < len(row) {
				raw = row[c]
			}
			if brTagRe.MatchString(raw) {
				hasMultiLine = true
			}
			nr[c] = formatInlineMarkdown(raw, workspacePath, true)
		}
		normRows[r] = nr
	}

	if !hasMultiLine {
		plainHeaders := make([]string, cols)
		plainRows := make([][]string, len(normRows))
		widths := make([]int, cols)
		for c := 0; c < cols; c++ {
			plainHeaders[c] = stripMarkdownForCodeTable(normHeaders[c])
			widths[c] = displayWidth(plainHeaders[c])
		}
		for r, row := range normRows {
			pr := make([]string, cols)
			for c := 0; c < cols; c++ {
				pr[c] = stripMarkdownForCodeTable(row[c])
				if w := displayWidth(pr[c]); w > widths[c] {
					widths[c] = w
				}
			}
			plainRows[r] = pr
		}
		totalWidth := 3 * (cols - 1)
		for _, w := range widths {
			totalWidth += w
		}
		if totalWidth <= compactTableMaxWidth {
			return renderCodeBlockTable(plainHeaders, plainRows, widths)
		}
	}

	return renderStructuredListTable(normHeaders, normRows)
}

func renderCodeBlockTable(headers []string, rows [][]string, widths []int) []string {
	var out []string
	out = append(out, "```text")
	out = append(out, formatAlignedRow(headers, widths))

	var sep strings.Builder
	for i, w := range widths {
		if i > 0 {
			sep.WriteString("-+-")
		}
		if w < 1 {
			w = 1
		}
		sep.WriteString(strings.Repeat("-", w))
	}
	out = append(out, sep.String())

	for _, row := range rows {
		out = append(out, formatAlignedRow(row, widths))
	}
	out = append(out, "```")
	return out
}

func formatAlignedRow(cells []string, widths []int) string {
	var b strings.Builder
	for i, cell := range cells {
		if i > 0 {
			b.WriteString(" | ")
		}
		b.WriteString(cell)
		if i < len(cells)-1 {
			pad := widths[i] - displayWidth(cell)
			if pad > 0 {
				b.WriteString(strings.Repeat(" ", pad))
			}
		}
	}
	return strings.TrimRight(b.String(), " ")
}

func renderStructuredListTable(headers []string, rows [][]string) []string {
	if len(rows) == 0 {
		return []string{"- **" + strings.Join(headers, " | ") + "**"}
	}
	var out []string
	for _, row := range rows {
		firstVal := strings.TrimSpace(row[0])
		if firstVal == "" {
			firstVal = "—"
		}
		if headers[0] != "" {
			out = append(out, "- **"+stripOuterBold(headers[0])+"**："+firstVal)
		} else {
			out = append(out, "- **"+stripOuterBold(firstVal)+"**")
		}
		for c := 1; c < len(headers); c++ {
			val := strings.TrimSpace(row[c])
			if val == "" {
				val = "—"
			}
			label := stripOuterBold(headers[c])
			if label != "" {
				out = append(out, "  - **"+label+"**："+val)
			} else {
				out = append(out, "  - "+val)
			}
		}
	}
	return out
}

func stripOuterBold(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "**") && strings.HasSuffix(s, "**") && len(s) > 4 {
		return strings.TrimSpace(s[2 : len(s)-2])
	}
	return s
}

func stripMarkdownForCodeTable(s string) string {
	s = strings.ReplaceAll(s, "`", "")
	for {
		next := inlineStyleRe.ReplaceAllStringFunc(s, func(match string) string {
			sub := inlineStyleRe.FindStringSubmatch(match)
			for i := 1; i < len(sub); i++ {
				if sub[i] != "" {
					return sub[i]
				}
			}
			return match
		})
		if next == s {
			break
		}
		s = next
	}
	// Replace masked HTTP links [text](url) with text inside code table
	s = replaceLinksInPlainText(s, "", true)
	return strings.TrimSpace(s)
}

func formatInlineMarkdown(line, workspacePath string, inTableCell bool) string {
	var out strings.Builder
	// noClose remembers backtick run lengths that already failed to find a
	// matching closer; a later opener of the same length searches a strict
	// subset of that range, so it cannot succeed either. This keeps
	// pathological inputs (many unmatched runs) from rescanning the tail.
	noClose := map[int]bool{}
	i := 0
	for i < len(line) {
		if line[i] == '`' {
			run := 1
			for i+run < len(line) && line[i+run] == '`' {
				run++
			}
			closeIdx := -1
			if !noClose[run] {
				if idx := findClosingBackticks(line, i+run, run); idx >= 0 {
					closeIdx = idx
				} else {
					noClose[run] = true
				}
			}
			if closeIdx >= 0 {
				out.WriteString(line[i : closeIdx+run])
				i = closeIdx + run
				continue
			}
			// Unpaired backtick run: keep it as literal text. Falling through
			// to the next-backtick scan would spin forever because
			// IndexByte finds the backtick at offset 0 and never advances.
			out.WriteString(line[i : i+run])
			i += run
			continue
		}

		// Scan until next backtick
		nextTick := strings.IndexByte(line[i:], '`')
		var seg string
		if nextTick < 0 {
			seg = line[i:]
			i = len(line)
		} else {
			seg = line[i : i+nextTick]
			i += nextTick
		}
		out.WriteString(transformPlainSegment(seg, workspacePath, inTableCell))
	}
	return out.String()
}

func findClosingBackticks(s string, start, run int) int {
	for i := start; i < len(s); i++ {
		if s[i] == '`' {
			k := 1
			for i+k < len(s) && s[i+k] == '`' {
				k++
			}
			if k == run {
				return i
			}
			i += k - 1
		}
	}
	return -1
}

func transformPlainSegment(seg, workspacePath string, inTableCell bool) string {
	if inTableCell {
		seg = brTagRe.ReplaceAllString(seg, " / ")
	} else {
		seg = brTagRe.ReplaceAllString(seg, "\n")
	}
	seg = detailsTagRe.ReplaceAllString(seg, "")
	seg = summaryTagRe.ReplaceAllString(seg, "**$1**")
	seg = replaceLinksInPlainText(seg, workspacePath, false)
	seg = footnoteRefRe.ReplaceAllString(seg, "[$1]")
	return seg
}

func replaceLinksInPlainText(seg, workspacePath string, stripHTTPToLabel bool) string {
	var b strings.Builder
	i := 0
	for i < len(seg) {
		// Skip escaped \[ or \!
		if seg[i] == '\\' && i+1 < len(seg) {
			b.WriteByte(seg[i])
			b.WriteByte(seg[i+1])
			i += 2
			continue
		}
		isImage := false
		start := i
		if seg[i] == '!' && i+1 < len(seg) && seg[i+1] == '[' {
			isImage = true
			start = i + 1
		} else if seg[i] != '[' {
			b.WriteByte(seg[i])
			i++
			continue
		}

		// Do not match footnote [^id]
		if !isImage && start+1 < len(seg) && seg[start+1] == '^' {
			b.WriteByte(seg[i])
			i++
			continue
		}

		label, target, endIdx, ok := parseMarkdownLink(seg, start)
		if !ok {
			b.WriteByte(seg[i])
			i++
			continue
		}

		b.WriteString(formatParsedLink(label, target, isImage, workspacePath, stripHTTPToLabel))
		i = endIdx
	}
	return b.String()
}

func parseMarkdownLink(s string, openBracket int) (label, target string, endIdx int, ok bool) {
	depth := 0
	closeBracket := -1
	for i := openBracket; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			continue
		}
		if s[i] == '[' {
			depth++
		} else if s[i] == ']' {
			depth--
			if depth == 0 {
				closeBracket = i
				break
			}
		}
	}
	if closeBracket < 0 || closeBracket+1 >= len(s) || s[closeBracket+1] != '(' {
		return "", "", 0, false
	}

	parenStart := closeBracket + 1
	pDepth := 0
	closeParen := -1
	for i := parenStart; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			continue
		}
		if s[i] == '(' {
			pDepth++
		} else if s[i] == ')' {
			pDepth--
			if pDepth == 0 {
				closeParen = i
				break
			}
		}
	}
	if closeParen < 0 {
		return "", "", 0, false
	}

	label = s[openBracket+1 : closeBracket]
	rawTarget := strings.TrimSpace(s[parenStart+1 : closeParen])
	if rawTarget == "" {
		return "", "", 0, false
	}
	// Strip optional title after whitespace unless wrapped in <...>
	if strings.HasPrefix(rawTarget, "<") {
		if gt := strings.IndexByte(rawTarget, '>'); gt > 1 {
			rawTarget = rawTarget[1:gt]
		}
	} else if sp := strings.IndexAny(rawTarget, " \t"); sp > 0 {
		rawTarget = rawTarget[:sp]
	}

	return label, rawTarget, closeParen + 1, true
}

func formatParsedLink(label, target string, isImage bool, workspacePath string, stripHTTPToLabel bool) string {
	lower := strings.ToLower(target)
	isHTTP := strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
	isDiscord := strings.HasPrefix(lower, "discord://")

	if isImage {
		if isHTTP {
			if stripHTTPToLabel {
				if strings.TrimSpace(label) != "" {
					return label
				}
				return target
			}
			if strings.TrimSpace(label) != "" {
				return "[图片: " + label + "](" + target + ")"
			}
			return target
		}
		if strings.HasPrefix(lower, "file://") {
			ref := shortenFileTarget(target, workspacePath)
			if strings.TrimSpace(label) != "" {
				return "图片: " + label + "（`" + ref + "`）"
			}
			return "图片（`" + ref + "`）"
		}
		if strings.TrimSpace(label) != "" {
			return "图片: " + label
		}
		return target
	}

	if isHTTP || isDiscord {
		if stripHTTPToLabel {
			if strings.TrimSpace(label) != "" {
				return label
			}
			return target
		}
		return "[" + label + "](" + target + ")"
	}

	if strings.HasPrefix(lower, "file://") {
		ref := shortenFileTarget(target, workspacePath)
		return formatFileReference(label, ref)
	}

	if strings.HasPrefix(lower, "mailto:") {
		addr := strings.TrimPrefix(target, target[:7])
		if strings.TrimSpace(label) == "" || strings.EqualFold(strings.TrimSpace(label), addr) {
			return addr
		}
		return label + " (" + addr + ")"
	}

	// Other non-HTTP URI schemes (conversation://, sidecar://, vscode://, etc.)
	if strings.Contains(target, "://") {
		if strings.TrimSpace(label) != "" {
			return label
		}
		return "`" + target + "`"
	}

	// Relative local path
	return formatFileReference(label, target)
}

func shortenFileTarget(rawTarget, workspacePath string) string {
	parsed, err := url.Parse(rawTarget)
	var filePath, frag string
	if err == nil && strings.EqualFold(parsed.Scheme, "file") {
		filePath = parsed.Path
		if unesc, uErr := url.PathUnescape(filePath); uErr == nil {
			filePath = unesc
		}
		frag = parsed.Fragment
	} else {
		rest := rawTarget[len("file://"):]
		if hash := strings.IndexByte(rest, '#'); hash >= 0 {
			filePath = rest[:hash]
			frag = rest[hash+1:]
		} else {
			filePath = rest
		}
	}

	// Normalize Windows drive letter in file:///C:/... if ever seen
	if len(filePath) >= 3 && filePath[0] == '/' && filePath[2] == ':' {
		filePath = filePath[1:]
	}
	cleanFile := filepath.Clean(filePath)

	displayPath := filepath.Base(cleanFile)
	if ws := strings.TrimSpace(workspacePath); ws != "" {
		cleanWS := filepath.Clean(ws)
		if rel, rErr := filepath.Rel(cleanWS, cleanFile); rErr == nil &&
			rel != "." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != ".." {
			displayPath = filepath.ToSlash(rel)
		}
	}
	if displayPath == "." || displayPath == string(filepath.Separator) || displayPath == "" {
		displayPath = filepath.ToSlash(cleanFile)
	}

	return displayPath + formatLineFragment(frag)
}

func formatLineFragment(frag string) string {
	frag = strings.TrimSpace(frag)
	if frag == "" {
		return ""
	}
	if strings.HasPrefix(frag, "L") && len(frag) > 1 && frag[1] >= '0' && frag[1] <= '9' {
		// Convert L10-L20 or L10 -> :10-20 or :10
		s := strings.TrimPrefix(frag, "L")
		s = strings.ReplaceAll(s, "-L", "-")
		return ":" + s
	}
	return "#" + frag
}

func formatFileReference(label, ref string) string {
	trimmedLabel := strings.TrimSpace(label)
	base := filepath.Base(strings.Split(ref, ":")[0])
	baseNoHash := filepath.Base(strings.Split(base, "#")[0])
	refNoFrag := strings.Split(strings.Split(ref, ":")[0], "#")[0]

	if trimmedLabel == "" ||
		trimmedLabel == ref ||
		trimmedLabel == refNoFrag ||
		trimmedLabel == base ||
		trimmedLabel == baseNoHash {
		return "`" + ref + "`"
	}
	return trimmedLabel + "（`" + ref + "`）"
}

func displayWidth(s string) int {
	w := 0
	for _, r := range s {
		w += runeDisplayWidth(r)
	}
	return w
}

func runeDisplayWidth(r rune) int {
	if r == 0 || unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) || unicode.Is(unicode.Cf, r) {
		return 0
	}
	// Variation selectors
	if (r >= 0xFE00 && r <= 0xFE0F) || (r >= 0xE0100 && r <= 0xE01EF) {
		return 0
	}
	if isWideRune(r) {
		return 2
	}
	return 1
}

func isWideRune(r rune) bool {
	return (r >= 0x1100 && r <= 0x115F) ||
		(r >= 0x231A && r <= 0x231B) ||
		(r >= 0x2329 && r <= 0x232A) ||
		(r >= 0x23E9 && r <= 0x23EC) ||
		r == 0x23F0 || r == 0x23F3 ||
		(r >= 0x25FD && r <= 0x25FE) ||
		(r >= 0x2614 && r <= 0x2615) ||
		(r >= 0x2648 && r <= 0x2653) ||
		r == 0x267F || r == 0x2693 || r == 0x26A1 ||
		(r >= 0x26AA && r <= 0x26AB) ||
		(r >= 0x26BD && r <= 0x26BE) ||
		(r >= 0x26C4 && r <= 0x26C5) ||
		r == 0x26CE || r == 0x26D4 || r == 0x26EA ||
		(r >= 0x26F2 && r <= 0x26F3) ||
		r == 0x26F5 || r == 0x26FA || r == 0x26FD ||
		r == 0x2705 || (r >= 0x270A && r <= 0x270B) ||
		r == 0x2728 || r == 0x274C || r == 0x274E ||
		(r >= 0x2753 && r <= 0x2755) || r == 0x2757 ||
		(r >= 0x2795 && r <= 0x2797) || r == 0x27B0 || r == 0x27BF ||
		(r >= 0x2B1B && r <= 0x2B1C) || r == 0x2B50 || r == 0x2B55 ||
		(r >= 0x2E80 && r <= 0x303E) ||
		(r >= 0x3041 && r <= 0x33FF) ||
		(r >= 0x3400 && r <= 0x4DBF) ||
		(r >= 0x4E00 && r <= 0xA4CF) ||
		(r >= 0xA960 && r <= 0xA97F) ||
		(r >= 0xAC00 && r <= 0xD7AF) ||
		(r >= 0xF900 && r <= 0xFAFF) ||
		(r >= 0xFE10 && r <= 0xFE19) ||
		(r >= 0xFE30 && r <= 0xFE6F) ||
		(r >= 0xFF01 && r <= 0xFF60) ||
		(r >= 0xFFE0 && r <= 0xFFE6) ||
		(r >= 0x1F000 && r <= 0x1FAFF) ||
		(r >= 0x20000 && r <= 0x3FFFD)
}

// SplitDiscordMessage splits text by newlines up to 3 chunks of <= limit runes,
// closing and reopening fenced code blocks across chunk boundaries.
// If > 3 chunks are needed, returns attachFull = true.
func SplitDiscordMessage(text string, limit int) (chunks []string, attachFull bool) {
	if limit <= 0 {
		limit = 1950
	}
	if utf8.RuneCountInString(text) <= limit {
		return []string{text}, false
	}

	lines := strings.Split(text, "\n")
	var cur strings.Builder
	curRunes := 0
	var activeFence fenceState

	flush := func(reopenAfter bool) {
		if cur.Len() == 0 {
			return
		}
		if activeFence.active {
			cur.WriteByte('\n')
			cur.WriteString(activeFence.closeMarker())
		}
		chunks = append(chunks, cur.String())
		cur.Reset()
		curRunes = 0
		if reopenAfter && activeFence.active {
			cur.WriteString(activeFence.header)
			curRunes = utf8.RuneCountInString(activeFence.header)
		}
	}

	for _, line := range lines {
		nextFence := updateFenceState(activeFence, line)
		closeReserve := 0
		if nextFence.active {
			closeReserve = 1 + utf8.RuneCountInString(nextFence.closeMarker())
		}

		lineRunes := utf8.RuneCountInString(line)
		overhead := 0
		if activeFence.active {
			overhead = utf8.RuneCountInString(activeFence.header) + 1 + 1 + utf8.RuneCountInString(activeFence.closeMarker())
		}
		lineNeed := lineRunes + closeReserve
		if activeFence.active {
			lineNeed += utf8.RuneCountInString(activeFence.header) + 1
		}

		// Handle a single line longer than available chunk capacity
		if lineNeed > limit && limit > overhead+1 {
			if cur.Len() > 0 {
				flush(activeFence.active)
			}
			maxPiece := limit - closeReserve
			if activeFence.active {
				maxPiece = limit - utf8.RuneCountInString(activeFence.header) - 1 - closeReserve
			}
			if maxPiece < 1 {
				maxPiece = limit
			}
			r := []rune(line)
			for len(r) > 0 {
				take := maxPiece
				if take > len(r) {
					take = len(r)
				}
				piece := string(r[:take])
				r = r[take:]
				if cur.Len() > 0 {
					cur.WriteByte('\n')
					curRunes++
				}
				cur.WriteString(piece)
				curRunes += take
				if len(r) > 0 {
					flush(true)
				}
			}
			activeFence = nextFence
			continue
		}

		addRunes := lineRunes
		if cur.Len() > 0 {
			addRunes++ // "\n"
		}
		if cur.Len() > 0 && curRunes+addRunes+closeReserve > limit {
			flush(activeFence.active)
		}

		if cur.Len() > 0 {
			cur.WriteByte('\n')
			curRunes++
		}
		cur.WriteString(line)
		curRunes += lineRunes
		activeFence = nextFence
	}

	if cur.Len() > 0 {
		flush(false)
	}
	if len(chunks) > 3 {
		return chunks, true
	}
	return chunks, false
}

// TruncateDiscordMarkdown truncates text to at most max runes while ensuring
// any open fenced code block is properly closed before returning.
func TruncateDiscordMarkdown(text string, max int) string {
	if max <= 0 {
		return ""
	}
	if utf8.RuneCountInString(text) <= max {
		return text
	}

	lines := strings.Split(text, "\n")
	var cur strings.Builder
	curRunes := 0
	var activeFence fenceState

	for _, line := range lines {
		nextFence := updateFenceState(activeFence, line)
		closeReserve := 0
		if nextFence.active {
			closeReserve = 1 + utf8.RuneCountInString(nextFence.closeMarker())
		}
		suffixReserve := 4 + closeReserve // "\n..." + optional closing fence

		lineRunes := utf8.RuneCountInString(line)
		addRunes := lineRunes
		if cur.Len() > 0 {
			addRunes++
		}
		if curRunes+addRunes+suffixReserve > max {
			avail := max - curRunes - 3 - closeReserve
			if cur.Len() > 0 {
				avail-- // leading "\n"
			}
			if avail > 0 {
				r := []rune(line)
				if avail > len(r) {
					avail = len(r)
				}
				if cur.Len() > 0 {
					cur.WriteByte('\n')
				}
				cur.WriteString(string(r[:avail]))
				activeFence = nextFence
			}
			break
		}
		if cur.Len() > 0 {
			cur.WriteByte('\n')
			curRunes++
		}
		cur.WriteString(line)
		curRunes += lineRunes
		activeFence = nextFence
	}

	result := strings.TrimRight(cur.String(), "\n") + "..."
	if activeFence.active {
		result += "\n" + activeFence.closeMarker()
	}
	return result
}

func updateFenceState(cur fenceState, line string) fenceState {
	if cur.active {
		if isClosingFence(line, cur.char, cur.length) {
			return fenceState{}
		}
		return cur
	}
	if opened, ok := parseOpeningFence(line); ok {
		return opened
	}
	return fenceState{}
}
