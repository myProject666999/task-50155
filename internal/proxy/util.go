package proxy

import (
	"strconv"
	"time"

	"jsonrpcproxy/internal/jsonlite"
)

// spanBytes resolves a span against the frame it came from.
func spanBytes(frame []byte, sp jsonlite.Span) []byte {
	return frame[sp.Start:sp.End]
}

// unquote decodes a JSON string token (including its quotes) into a Go string.
// It handles the common escapes without invoking encoding/json, keeping the
// routing hot path allocation-light.
func unquote(token []byte) string {
	if len(token) < 2 || token[0] != '"' || token[len(token)-1] != '"' {
		return string(token)
	}
	raw := token[1 : len(token)-1]
	if !containsBackslash(raw) {
		return string(raw)
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		c := raw[i]
		if c != '\\' {
			out = append(out, c)
			i++
			continue
		}
		if i+1 >= len(raw) {
			break
		}
		switch raw[i+1] {
		case '"':
			out = append(out, '"')
		case '\\':
			out = append(out, '\\')
		case '/':
			out = append(out, '/')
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
			if i+6 <= len(raw) {
				if v, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 32); err == nil {
					// Combine surrogate pair if present.
					if v >= 0xD800 && v <= 0xDBFF && i+12 <= len(raw) &&
						raw[i+6] == '\\' && raw[i+7] == 'u' {
						if v2, err2 := strconv.ParseUint(string(raw[i+8:i+12]), 16, 32); err2 == nil &&
							v2 >= 0xDC00 && v2 <= 0xDFFF {
							r := 0x10000 + (v-0xD800)<<10 + (v2 - 0xDC00)
							var buf [4]byte
							n := encodeRune(buf[:], rune(r))
							out = append(out, buf[:n]...)
							i += 12
							continue
						}
					}
					var buf [4]byte
					n := encodeRune(buf[:], rune(v))
					out = append(out, buf[:n]...)
					i += 6
					continue
				}
			}
			out = append(out, raw[i:i+2]...)
		default:
			out = append(out, raw[i+1])
		}
		i += 2
	}
	return string(out)
}

func containsBackslash(b []byte) bool {
	for _, c := range b {
		if c == '\\' {
			return true
		}
	}
	return false
}

// encodeRune is a tiny utf8.EncodeRune equivalent avoiding the import name clash.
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

// quoteString produces a JSON string token for a Go string.
func quoteString(s string) []byte {
	out := make([]byte, 0, len(s)+2)
	out = append(out, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			out = append(out, '\\', '"')
		case '\\':
			out = append(out, '\\', '\\')
		case '\n':
			out = append(out, '\\', 'n')
		case '\r':
			out = append(out, '\\', 'r')
		case '\t':
			out = append(out, '\\', 't')
		default:
			if c < 0x20 {
				const hex = "0123456789abcdef"
				out = append(out, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xF])
			} else {
				out = append(out, c)
			}
		}
	}
	out = append(out, '"')
	return out
}

// scanInt parses a JSON number span as milliseconds.
func scanInt(frame []byte, sp jsonlite.Span) (int64, error) {
	tok := spanBytes(frame, sp)
	return strconv.ParseInt(string(tok), 10, 64)
}

// msTimeout converts a millisecond scalar into a duration.
func msTimeout(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }

// rewriteMethod returns a copy of frame with its "method" value replaced by
// newMethod. All other fields (jsonrpc, id, params, tool, timeout) are copied
// byte-for-byte, so large params are never re-encoded.
func rewriteMethod(frame []byte, ins jsonlite.Result, newMethod string) []byte {
	sp, ok := ins.Field("method", frame)
	if !ok {
		return frame
	}
	out := make([]byte, 0, len(frame)+len(newMethod)+2)
	out = append(out, frame[:sp.Start]...)
	out = append(out, quoteString(newMethod)...)
	out = append(out, frame[sp.End:]...)
	return out
}

func safeID(env envelope) []byte {
	if env.hasID {
		return env.id
	}
	return []byte("null")
}

// joinArray concatenates pre-serialized JSON objects into one JSON array with
// a single allocation (avoiding reflection on the hot path).
func joinArray(parts [][]byte) []byte {
	total := 2
	for _, p := range parts {
		total += len(p) + 1
	}
	out := make([]byte, 0, total)
	out = append(out, '[')
	for i, p := range parts {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, p...)
	}
	out = append(out, ']')
	return out
}
