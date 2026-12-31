package sensitive

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
)

// maxLineBytes bounds how much of one log line is examined. A longer line is
// still counted and read to its end; only the excess is not matched.
const maxLineBytes = 1 << 20

// Finding is one distinct potential leak in one container: a pattern that
// matched one distinct value, however many times that value was logged.
//
// It records where the value was first seen and how long it was, never the
// value itself.
type Finding struct {
	Rule string
	// Source is "current" or "previous".
	Source   string
	Line     int
	ValueLen int
	// Count is how many times the same value matched, across both logs.
	Count int
}

type findingKey struct {
	rule string
	fp   [sha256.Size]byte
}

// ContainerScan accumulates the findings of one container across its current
// and previous log. Sharing one ContainerScan between the two is what keeps a
// secret logged before and after a restart from being reported twice.
//
// A fingerprint of each value is held in memory to tell values apart. It is
// never written anywhere and is discarded with the ContainerScan.
type ContainerScan struct {
	seen  map[findingKey]*Finding
	order []*Finding

	// Lines and Bytes are what was read; Streams how many logs; Truncated how
	// many of them hit the byte limit.
	Lines     int
	Bytes     int64
	Streams   int
	Truncated int
}

// NewContainerScan returns an empty ContainerScan.
func NewContainerScan() *ContainerScan {
	return &ContainerScan{seen: map[findingKey]*Finding{}}
}

// Findings returns the distinct findings in the order first seen.
func (c *ContainerScan) Findings() []Finding {
	out := make([]Finding, len(c.order))
	for i, f := range c.order {
		out[i] = *f
	}
	return out
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// ScanStream scans one log. source labels it ("current" or "previous") in the
// findings. maxBytes > 0 stops the read after that many bytes and counts the
// log as truncated. An error from the stream is returned after the lines that
// were read have been scanned and counted.
func (c *ContainerScan) ScanStream(r io.Reader, source string, rules []*Rule, maxBytes int64) error {
	c.Streams++
	src := r
	if maxBytes > 0 {
		src = io.LimitReader(r, maxBytes+1)
	}
	cr := &countingReader{r: src}
	br := bufio.NewReaderSize(cr, 64<<10)

	var (
		line   []byte
		lineNo int
	)
	flush := func() {
		lineNo++
		c.Lines++
		c.scanLine(string(line), source, lineNo, rules)
		line = line[:0]
	}
	var readErr error
	for {
		chunk, isPrefix, err := br.ReadLine()
		if len(chunk) > 0 && len(line) < maxLineBytes {
			room := maxLineBytes - len(line)
			if len(chunk) > room {
				chunk = chunk[:room]
			}
			line = append(line, chunk...)
		}
		if err != nil {
			if len(line) > 0 {
				flush()
			}
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			break
		}
		if !isPrefix {
			flush()
		}
	}
	c.Bytes += cr.n
	if maxBytes > 0 && cr.n > maxBytes {
		c.Truncated++
	}
	return readErr
}

func (c *ContainerScan) scanLine(line, source string, lineNo int, rules []*Rule) {
	for _, h := range matchLine(rules, line) {
		value := line[h.start:h.end]
		key := findingKey{rule: h.rule.Name, fp: sha256.Sum256([]byte(value))}
		if f, ok := c.seen[key]; ok {
			f.Count++
			continue
		}
		f := &Finding{Rule: h.rule.Name, Source: source, Line: lineNo, ValueLen: len(value), Count: 1}
		c.seen[key] = f
		c.order = append(c.order, f)
	}
}

type hit struct {
	rule       *Rule
	start, end int // byte span of the secret value within the line
}

// matchLine returns the secret values in line. Rules are tried in order and a
// value already claimed by an earlier rule is not claimed again, so a bearer
// token that also looks like an "authorization" value is one hit, named by the
// more specific rule.
func matchLine(rules []*Rule, line string) []hit {
	var (
		hits    []hit
		lower   string
		lowered bool
	)
	for _, r := range rules {
		if len(r.keywords) > 0 {
			if !lowered {
				lower, lowered = strings.ToLower(line), true
			}
			if !containsAny(lower, r.keywords) {
				continue
			}
		}
		for _, m := range r.re.FindAllStringSubmatchIndex(line, -1) {
			s, e := m[0], m[1]
			if r.group > 0 {
				s, e = m[2*r.group], m[2*r.group+1]
			}
			if s < 0 || e <= s || overlaps(hits, s, e) || isPlaceholder(line[s:e]) {
				continue
			}
			hits = append(hits, hit{rule: r, start: s, end: e})
		}
	}
	return hits
}

func containsAny(s string, subs []string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func overlaps(hits []hit, s, e int) bool {
	for _, h := range hits {
		if s < h.end && h.start < e {
			return true
		}
	}
	return false
}

// placeholders are values that name the absence or the hiding of a secret, or
// are English words that follow "password:" in an error message. Reporting
// them would bury the real findings.
var placeholders = map[string]bool{
	"redacted": true, "masked": true, "hidden": true, "removed": true, "filtered": true,
	"secret": true, "password": true, "passwd": true, "token": true, "apikey": true,
	"changeme": true, "null": true, "nil": true, "none": true, "true": true, "false": true,
	"empty": true, "unknown": true, "required": true, "missing": true, "invalid": true,
	"incorrect": true, "provided": true, "string": true, "value": true, "example": true,
	"undefined": true, "unset": true, "notset": true, "not": true, "found": true, "failed": true,
	"error": true, "mismatch": true, "expired": true, "denied": true, "specified": true,
	"read-only": true, "permission": true,
}

// isPlaceholder reports whether v is not a real secret value.
func isPlaceholder(v string) bool {
	if strings.HasPrefix(v, "$") || strings.HasPrefix(v, "{{") || strings.HasPrefix(v, "%") ||
		(strings.HasPrefix(v, "<") && strings.HasSuffix(v, ">")) {
		return true
	}
	t := strings.ToLower(strings.Trim(v, "<>[]{}()$*\"'`.-_"))
	if t == "" || placeholders[t] {
		return true
	}
	if strings.Contains(t, "redacted") || strings.Contains(t, "masked") ||
		t == "sensitive" || strings.HasPrefix(t, "sensitive-") || strings.HasPrefix(t, "sensitive_") {
		return true
	}
	// "********", "xxxxxxxx", "........": one character repeated.
	for i := 1; i < len(v); i++ {
		if v[i] != v[0] {
			return false
		}
	}
	return len(v) > 1
}
