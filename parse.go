package batchsum

import (
	"bytes"
	"math"
	"strconv"
)

// Line validation and field extraction.
//
// The hand-written parser below both validates a line as JSON and extracts the
// fields the aggregator needs: the custom_id, response.status_code, the
// top-level error, and usage. It walks every byte of the line, so a line it
// accepts is fully valid JSON, but it never materializes the response text.
// That is what keeps reply bodies out of memory: only the winning response's
// raw bytes are spooled, never decoded.
//
// It accepts what encoding/json accepts: RFC 8259 whitespace, string escapes,
// number grammar, and the JSON5-style trailing-comma-free forms. Nesting is
// bounded at maxDepth like encoding/json.
func validLine(line []byte) bool {
	var rec lineRec
	return parseLine(line, &rec) != ReasonInvalidJSON
}

// maxDepth mirrors encoding/json's nesting limit.
const maxDepth = 10000

var (
	litTrue  = []byte("true")
	litFalse = []byte("false")
	litNull  = []byte("null")

	kCustomID = []byte("custom_id")
	kError    = []byte("error")
	kResponse = []byte("response")
	kStatus   = []byte("status_code")
	kBody     = []byte("body")
	kUsage    = []byte("usage")
	kTotal    = []byte("total_tokens")
)

// lineRec holds the fields the aggregator needs from one line. Byte slices
// alias the input line; they are valid until the line buffer is reused.
type lineRec struct {
	id        []byte
	idPresent bool
	idString  bool

	status    int64
	hasStatus bool

	// hasError is true when the top-level error field holds anything other
	// than null or an empty string.
	hasError bool

	usage    int64
	hasUsage bool

	// response is the raw JSON value of "response" (nil when absent or null).
	response []byte
}

func (r *lineRec) success() bool {
	return r.hasStatus && r.status == 200 && !r.hasError
}

type lineParser struct {
	b     []byte
	i     int
	depth int
}

func (p *lineParser) eof() bool { return p.i >= len(p.b) }

func (p *lineParser) peek() byte {
	if p.i < len(p.b) {
		return p.b[p.i]
	}
	return 0
}

func (p *lineParser) skipSpace() {
	for p.i < len(p.b) {
		switch p.b[p.i] {
		case ' ', '\t', '\r', '\n':
			p.i++
		default:
			return
		}
	}
}

func (p *lineParser) expect(c byte) bool {
	if p.eof() || p.b[p.i] != c {
		return false
	}
	p.i++
	return true
}

// stringToken parses a JSON string. dec is the decoded value, aliasing the raw
// content when there are no escapes. The cursor is left after the closing
// quote.
func (p *lineParser) stringToken() (dec []byte, ok bool) {
	if !p.expect('"') {
		return nil, false
	}
	start := p.i
	for p.i < len(p.b) {
		// Jump to the next quote or backslash with the optimized scan: two
		// SIMD IndexByte scans are faster than IndexAny for a 2-char set.
		rest := p.b[p.i:]
		q := bytes.IndexByte(rest, '"')
		bs := bytes.IndexByte(rest, '\\')
		rel := q
		if bs >= 0 && (rel < 0 || bs < rel) {
			rel = bs
		}
		if rel < 0 {
			return nil, false
		}
		p.i += rel
		if p.b[p.i] == '"' {
			raw := p.b[start:p.i]
			p.i++
			// raw has no control bytes if we reached the closing quote without
			// seeing one; the scan below rejects any control byte.
			if bytes.IndexByte(raw, '\\') < 0 {
				return raw, true
			}
			return decodeJSONString(raw)
		}
		// A backslash: validate its escape and step over it.
		if p.i+1 >= len(p.b) {
			return nil, false
		}
		switch e := p.b[p.i+1]; e {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			p.i += 2
		case 'u':
			if p.i+5 >= len(p.b) {
				return nil, false
			}
			if _, good := hex4(p.b[p.i+2 : p.i+6]); !good {
				return nil, false
			}
			p.i += 6
		default:
			return nil, false
		}
	}
	return nil, false
}


func hasEscape(b []byte) bool {
	for _, c := range b {
		if c == '\\' {
			return true
		}
	}
	return false
}

// decodeJSONString decodes escape sequences in a JSON string's raw content.
// The input has already been validated by stringToken.
func decodeJSONString(raw []byte) ([]byte, bool) {
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			out = append(out, c)
			continue
		}
		i++
		if i >= len(raw) {
			return nil, false
		}
		switch raw[i] {
		case '"', '\\', '/':
			out = append(out, raw[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(raw) {
				return nil, false
			}
			r1, good := hex4(raw[i+1 : i+5])
			if !good {
				return nil, false
			}
			i += 4
			if r1 >= 0xD800 && r1 <= 0xDBFF && i+6 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
				if r2, ok2 := hex4(raw[i+3 : i+7]); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
					r := 0x10000 + (rune(r1)-0xD800)<<10 + (rune(r2) - 0xDC00)
					out = appendRune(out, r)
					i += 6
					continue
				}
			}
			if r1 >= 0xD800 && r1 <= 0xDFFF {
				r1 = 0xFFFD // lone surrogate, matching encoding/json
			}
			out = appendRune(out, rune(r1))
		default:
			return nil, false
		}
	}
	return out, true
}

func hex4(b []byte) (int, bool) {
	if len(b) < 4 {
		return 0, false
	}
	v := 0
	for _, c := range b[:4] {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= int(c - '0')
		case c >= 'a' && c <= 'f':
			v |= int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= int(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

func appendRune(b []byte, r rune) []byte {
	var tmp [4]byte
	n := encodeRune(tmp[:], r)
	return append(b, tmp[:n]...)
}

func encodeRune(p []byte, r rune) int {
	switch {
	case r < 0x80:
		p[0] = byte(r)
		return 1
	case r < 0x800:
		p[0] = 0xC0 | byte(r>>6)
		p[1] = 0x80 | byte(r)&0x3F
		return 2
	case r < 0x10000:
		p[0] = 0xE0 | byte(r>>12)
		p[1] = 0x80 | byte(r>>6)&0x3F
		p[2] = 0x80 | byte(r)&0x3F
		return 3
	default:
		p[0] = 0xF0 | byte(r>>18)
		p[1] = 0x80 | byte(r>>12)&0x3F
		p[2] = 0x80 | byte(r>>6)&0x3F
		p[3] = 0x80 | byte(r)&0x3F
		return 4
	}
}

// numberToken validates a JSON number at the cursor and returns its text.
func (p *lineParser) numberToken() ([]byte, bool) {
	start := p.i
	if p.peek() == '-' {
		p.i++
	}
	if p.eof() {
		return nil, false
	}
	switch {
	case p.b[p.i] == '0':
		p.i++
	case p.b[p.i] >= '1' && p.b[p.i] <= '9':
		for !p.eof() && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	default:
		return nil, false
	}
	if p.peek() == '.' {
		p.i++
		if p.eof() || p.b[p.i] < '0' || p.b[p.i] > '9' {
			return nil, false
		}
		for !p.eof() && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	}
	if c := p.peek(); c == 'e' || c == 'E' {
		p.i++
		if c := p.peek(); c == '+' || c == '-' {
			p.i++
		}
		if p.eof() || p.b[p.i] < '0' || p.b[p.i] > '9' {
			return nil, false
		}
		for !p.eof() && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	}
	return p.b[start:p.i], true
}

// skipValue validates and consumes one JSON value.
func (p *lineParser) skipValue() bool {
	p.skipSpace()
	if p.eof() {
		return false
	}
	switch p.b[p.i] {
	case '"':
		_, ok := p.stringToken()
		return ok
	case '{':
		return p.skipContainer('}', true)
	case '[':
		return p.skipContainer(']', false)
	case 't':
		if p.i+4 <= len(p.b) && bytes.Equal(p.b[p.i:p.i+4], litTrue) {
			p.i += 4
			return true
		}
		return false
	case 'f':
		if p.i+5 <= len(p.b) && bytes.Equal(p.b[p.i:p.i+5], litFalse) {
			p.i += 5
			return true
		}
		return false
	case 'n':
		if p.i+4 <= len(p.b) && bytes.Equal(p.b[p.i:p.i+4], litNull) {
			p.i += 4
			return true
		}
		return false
	default:
		_, ok := p.numberToken()
		return ok
	}
}

func (p *lineParser) skipContainer(closing byte, isObject bool) bool {
	if p.depth++; p.depth > maxDepth {
		return false
	}
	p.i++
	p.skipSpace()
	if p.expect(closing) {
		p.depth--
		return true
	}
	for {
		if isObject {
			if _, ok := p.stringToken(); !ok {
				return false
			}
			p.skipSpace()
			if !p.expect(':') {
				return false
			}
		}
		if !p.skipValue() {
			return false
		}
		p.skipSpace()
		if p.expect(closing) {
			p.depth--
			return true
		}
		if !p.expect(',') {
			return false
		}
	}
}

func (p *lineParser) atNull() bool {
	return p.i+4 <= len(p.b) && bytes.Equal(p.b[p.i:p.i+4], litNull)
}

// parseLine parses one line. On success r is filled and an empty Reason is
// returned. Anything after the top-level object is rejected as invalid JSON.
func parseLine(line []byte, r *lineRec) Reason {
	*r = lineRec{}
	p := &lineParser{b: line}
	p.skipSpace()
	if !p.expect('{') {
		return ReasonInvalidJSON
	}
	p.skipSpace()
	if p.eof() {
		return ReasonInvalidJSON
	}
	if p.b[p.i] == '}' {
		p.i++
	} else {
		for {
			key, ok := p.stringToken()
			if !ok {
				return ReasonInvalidJSON
			}
			p.skipSpace()
			if !p.expect(':') {
				return ReasonInvalidJSON
			}
			p.skipSpace()
			if !p.parseField(key, r) {
				return ReasonInvalidJSON
			}
			p.skipSpace()
			if p.eof() {
				return ReasonInvalidJSON
			}
			switch p.b[p.i] {
			case ',':
				p.i++
				p.skipSpace()
				if p.eof() {
					return ReasonInvalidJSON
				}
			case '}':
				p.i++
				goto done
			default:
				return ReasonInvalidJSON
			}
		}
	}
done:
	p.skipSpace()
	if !p.eof() {
		return ReasonInvalidJSON
	}
	if !r.idPresent {
		return ReasonMissingCustomID
	}
	if !r.idString {
		return ReasonCustomIDNotStr
	}
	return ""
}

func (p *lineParser) parseField(key []byte, r *lineRec) bool {
	switch {
	case bytes.Equal(key, kCustomID):
		if p.peek() == '"' {
			dec, ok := p.stringToken()
			if !ok {
				return false
			}
			r.id = dec
			r.idPresent = true
			r.idString = true
			return true
		}
		r.idPresent = true
		r.idString = false
		return p.skipValue()
	case bytes.Equal(key, kError):
		r.hasError = false
		if p.peek() == '"' {
			dec, ok := p.stringToken()
			if !ok {
				return false
			}
			if len(dec) > 0 {
				r.hasError = true
			}
			return true
		}
		if p.atNull() {
			p.i += 4
			return true
		}
		r.hasError = true
		return p.skipValue()
	case bytes.Equal(key, kResponse):
		if p.peek() != '{' {
			return p.skipValue()
		}
		start := p.i
		if !p.parseResponse(r) {
			return false
		}
		r.response = p.b[start:p.i]
		return true
	default:
		return p.skipValue()
	}
}

func (p *lineParser) parseResponse(r *lineRec) bool {
	if !p.expect('{') {
		return false
	}
	p.skipSpace()
	if p.expect('}') {
		return true
	}
	for {
		key, ok := p.stringToken()
		if !ok {
			return false
		}
		p.skipSpace()
		if !p.expect(':') {
			return false
		}
		p.skipSpace()
		switch {
		case bytes.Equal(key, kStatus):
			if v, ok := p.statusValue(); ok {
				r.status = v
				r.hasStatus = true
			} else if !p.skipValue() {
				return false
			}
		case bytes.Equal(key, kBody):
			if p.peek() == '{' {
				if !p.parseBody(r) {
					return false
				}
			} else if !p.skipValue() {
				return false
			}
		case bytes.Equal(key, kUsage):
			if p.peek() == '{' {
				var u usageVal
				if !p.parseUsage(&u) {
					return false
				}
				r.usage = u.value()
				r.hasUsage = true
			} else if !p.skipValue() {
				return false
			}
		default:
			if !p.skipValue() {
				return false
			}
		}
		p.skipSpace()
		if p.expect('}') {
			return true
		}
		if !p.expect(',') {
			return false
		}
		p.skipSpace()
	}
}

func (p *lineParser) statusValue() (int64, bool) {
	if p.peek() == '"' {
		dec, ok := p.stringToken()
		if !ok {
			return 0, false
		}
		return parseLong(dec)
	}
	tok, ok := p.numberToken()
	if !ok {
		return 0, false
	}
	if v, good := parseLong(tok); good {
		return v, true
	}
	return integralFloat(tok)
}

func (p *lineParser) parseBody(r *lineRec) bool {
	if !p.expect('{') {
		return false
	}
	p.skipSpace()
	if p.expect('}') {
		return true
	}
	for {
		key, ok := p.stringToken()
		if !ok {
			return false
		}
		p.skipSpace()
		if !p.expect(':') {
			return false
		}
		p.skipSpace()
		if bytes.Equal(key, kUsage) && p.peek() == '{' {
			var u usageVal
			if !p.parseUsage(&u) {
				return false
			}
			r.usage = u.value()
			r.hasUsage = true
		} else if !p.skipValue() {
			return false
		}
		p.skipSpace()
		if p.expect('}') {
			return true
		}
		if !p.expect(',') {
			return false
		}
		p.skipSpace()
	}
}

// parseUsage reads a usage object. When total_tokens is present it defines the
// value; otherwise every integer member is summed. Missing or non-integer
// members contribute zero and nested containers are ignored. The object is
// streamed, never materialized.
func (p *lineParser) parseUsage(u *usageVal) bool {
	if !p.expect('{') {
		return false
	}
	p.skipSpace()
	if p.expect('}') {
		return true
	}
	var sum, total usageVal
	hasTotal := false
	for {
		key, ok := p.stringToken()
		if !ok {
			return false
		}
		p.skipSpace()
		if !p.expect(':') {
			return false
		}
		p.skipSpace()
		isTotal := bytes.Equal(key, kTotal)
		c := p.peek()
		if !p.eof() && (c == '-' || (c >= '0' && c <= '9')) {
			tok, ok := p.numberToken()
			if !ok {
				return false
			}
			var n usageVal
			if parseUsageInteger(tok, &n, true) {
				if isTotal {
					total = n
					hasTotal = true
				} else {
					sum.add(&n)
				}
			}
		} else if !p.skipValue() {
			return false
		}
		p.skipSpace()
		if p.expect('}') {
			if hasTotal {
				*u = total
			} else {
				*u = sum
			}
			return true
		}
		if !p.expect(',') {
			return false
		}
		p.skipSpace()
	}
}

func parseLong(b []byte) (int64, bool) {
	i := 0
	neg := false
	if i < len(b) && (b[i] == '-' || b[i] == '+') {
		neg = b[i] == '-'
		i++
	}
	if i >= len(b) {
		return 0, false
	}
	var v int64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		if v > math.MaxInt64/10 {
			return 0, false
		}
		v = v*10 + int64(c-'0')
		if v < 0 {
			return 0, false
		}
	}
	if neg {
		v = -v
	}
	return v, true
}

// integralFloat reports whether a float token denotes an integer fitting in
// int64 (e.g. a status code written as 200.0 or 2e2).
func integralFloat(tok []byte) (int64, bool) {
	f, err := strconv.ParseFloat(string(tok), 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	if f != math.Trunc(f) || f < math.MinInt64+1 || f > math.MaxInt64 {
		return 0, false
	}
	return int64(f), true
}
