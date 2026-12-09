// Package jsonlite is a single-pass, allocation-free JSON validator/scanner.
//
// It does not decode JSON values: it validates a complete JSON document and
// reports the byte spans of the top-level object's fields (in document order)
// and the top-level array's elements. Keeping values as raw byte spans lets
// the proxy route messages without ever decoding their IDs or payloads, so
// 64-bit-and-beyond integer IDs round-trip bit-for-bit and large results are
// never copied into interface{} trees.
package jsonlite

import (
	"errors"
	"fmt"
)

// MaxDepth is the maximum nesting depth accepted.
const MaxDepth = 10000

// Kind identifies the top-level JSON value of a document.
type Kind uint8

const (
	Invalid Kind = iota
	Object
	Array
	Scalar
)

// Field is one top-level object field. Key is the raw span of the key text
// without its quotes, inside the inspected document; Value is the value span.
type Field struct {
	Key   Span
	Value Span
}

// Span is a half-open byte range [Start, End) inside the inspected document.
type Span struct {
	Start int
	End   int
}

// Result is the outcome of inspecting a complete JSON document.
type Result struct {
	Kind     Kind
	Fields   []Field // top-level fields, in document order (Kind == Object)
	Elements []Span  // top-level element spans (Kind == Array)
}

// Error describes a JSON syntax violation at a byte offset.
type Error struct {
	Offset int
	Msg    string
}

func (e *Error) Error() string { return fmt.Sprintf("invalid JSON at byte %d: %s", e.Offset, e.Msg) }

// ErrTrailingData is returned when non-whitespace follows the top-level value.
var ErrTrailingData = errors.New("trailing data after JSON document")

type scanner struct {
	buf []byte
}

// Inspect validates buf as one complete JSON document and reports its
// top-level structure. The returned slices alias the supplied scratch slices
// (grown when needed), so a reused pair of scratch slices gives zero heap
// allocation on the hot path.
func Inspect(buf []byte, fieldScratch []Field, spanScratch []Span) (Result, []Field, []Span, error) {
	s := scanner{buf: buf}
	i := s.skipWS(0)
	if i == len(buf) {
		return Result{}, fieldScratch, spanScratch, &Error{Offset: i, Msg: "empty document"}
	}
	res := Result{}
	switch buf[i] {
	case '{':
		fields, ni, err := s.parseObject(i, 1, fieldScratch)
		if err != nil {
			return Result{}, fields, spanScratch, err
		}
		res.Kind = Object
		res.Fields = fields
		i = ni
	case '[':
		elems, ni, err := s.parseArray(i, 1, spanScratch)
		if err != nil {
			return Result{}, fieldScratch, elems, err
		}
		res.Kind = Array
		res.Elements = elems
		i = ni
	default:
		ni, err := s.parseValue(i, 1)
		if err != nil {
			return Result{}, fieldScratch, spanScratch, err
		}
		res.Kind = Scalar
		i = ni
	}
	j := s.skipWS(i)
	if j != len(buf) {
		return Result{}, fieldScratch, spanScratch, &Error{Offset: j, Msg: ErrTrailingData.Error()}
	}
	return res, fieldScratch, spanScratch, nil
}

func (s *scanner) err(at int, msg string) error { return &Error{Offset: at, Msg: msg} }

func (s *scanner) skipWS(i int) int {
	b := s.buf
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// parseObject parses an object whose opening brace is at i. Only top-level
// objects (depth == 1) capture field spans.
func (s *scanner) parseObject(i, depth int, fields []Field) ([]Field, int, error) {
	if depth > MaxDepth {
		return fields, i, s.err(i, "nesting too deep")
	}
	b := s.buf
	i++ // '{'
	i = s.skipWS(i)
	if i >= len(b) {
		return fields, i, s.err(i, "unterminated object")
	}
	if b[i] == '}' {
		return fields, i + 1, nil
	}
	for {
		i = s.skipWS(i)
		if i >= len(b) || b[i] != '"' {
			return fields, i, s.err(i, "expected string key")
		}
		keyStart := i + 1
		ni, err := s.parseString(i)
		if err != nil {
			return fields, i, err
		}
		keyEnd := ni - 1 // closing quote index
		i = s.skipWS(ni)
		if i >= len(b) || b[i] != ':' {
			return fields, i, s.err(i, "expected ':' after key")
		}
		i = s.skipWS(i + 1)
		if i >= len(b) {
			return fields, i, s.err(i, "missing value")
		}
		valStart := i
		ni, err = s.parseValue(i, depth+1)
		if err != nil {
			return fields, i, err
		}
		if depth == 1 {
			fields = append(fields, Field{
				Key:   Span{Start: keyStart, End: keyEnd},
				Value: Span{Start: valStart, End: ni},
			})
		}
		i = s.skipWS(ni)
		if i >= len(b) {
			return fields, i, s.err(i, "unterminated object")
		}
		switch b[i] {
		case ',':
			i++
			continue
		case '}':
			return fields, i + 1, nil
		default:
			return fields, i, s.err(i, "expected ',' or '}'")
		}
	}
}

// parseArray parses an array whose opening bracket is at i. Only top-level
// arrays (depth == 1) capture element spans.
func (s *scanner) parseArray(i, depth int, elems []Span) ([]Span, int, error) {
	if depth > MaxDepth {
		return elems, i, s.err(i, "nesting too deep")
	}
	b := s.buf
	i++ // '['
	i = s.skipWS(i)
	if i >= len(b) {
		return elems, i, s.err(i, "unterminated array")
	}
	if b[i] == ']' {
		return elems, i + 1, nil
	}
	for {
		i = s.skipWS(i)
		if i >= len(b) {
			return elems, i, s.err(i, "unterminated array")
		}
		elemStart := i
		ni, err := s.parseValue(i, depth+1)
		if err != nil {
			return elems, i, err
		}
		if depth == 1 {
			elems = append(elems, Span{Start: elemStart, End: ni})
		}
		i = s.skipWS(ni)
		if i >= len(b) {
			return elems, i, s.err(i, "unterminated array")
		}
		switch b[i] {
		case ',':
			i++
			continue
		case ']':
			return elems, i + 1, nil
		default:
			return elems, i, s.err(i, "expected ',' or ']'")
		}
	}
}

func (s *scanner) parseValue(i, depth int) (int, error) {
	if depth > MaxDepth {
		return i, s.err(i, "nesting too deep")
	}
	b := s.buf
	if i >= len(b) {
		return i, s.err(i, "unexpected end of input")
	}
	switch b[i] {
	case '{':
		_, ni, err := s.parseObject(i, depth, nil)
		return ni, err
	case '[':
		_, ni, err := s.parseArray(i, depth, nil)
		return ni, err
	case '"':
		return s.parseString(i)
	case 't':
		return s.parseLiteral(i, "true")
	case 'f':
		return s.parseLiteral(i, "false")
	case 'n':
		return s.parseLiteral(i, "null")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return s.parseNumber(i)
	default:
		return i, s.err(i, "unexpected token")
	}
}

func (s *scanner) parseLiteral(i int, lit string) (int, error) {
	b := s.buf
	if i+len(lit) > len(b) || string(b[i:i+len(lit)]) != lit {
		return i, s.err(i, "invalid literal")
	}
	return i + len(lit), nil
}

func (s *scanner) parseString(i int) (int, error) {
	b := s.buf
	i++ // opening quote
	for i < len(b) {
		c := b[i]
		switch {
		case c == '"':
			return i + 1, nil
		case c == '\\':
			if i+1 >= len(b) {
				return i, s.err(i, "unterminated escape")
			}
			esc := b[i+1]
			switch esc {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i += 2
			case 'u':
				if i+6 > len(b) {
					return i, s.err(i, "incomplete unicode escape")
				}
				for k := i + 2; k < i+6; k++ {
					if !isHex(b[k]) {
						return i, s.err(k, "invalid unicode escape")
					}
				}
				if isHighSurrogate(b[i:]) {
					if i+12 > len(b) || b[i+6] != '\\' || b[i+7] != 'u' ||
						!isLowSurrogate(b[i+6:]) {
						return i, s.err(i, "high surrogate without low surrogate")
					}
					i += 12
				} else {
					i += 6
				}
			default:
				return i, s.err(i+1, "invalid escape character")
			}
		case c < 0x20:
			return i, s.err(i, "unescaped control character in string")
		default:
			i++
		}
	}
	return i, s.err(i, "unterminated string")
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func hexVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	default:
		return int(c-'A') + 10
	}
}

func isHighSurrogate(p []byte) bool {
	if len(p) < 6 || p[0] != '\\' || p[1] != 'u' {
		return false
	}
	v := hexVal(p[2])<<12 | hexVal(p[3])<<8 | hexVal(p[4])<<4 | hexVal(p[5])
	return v >= 0xD800 && v <= 0xDBFF
}

func isLowSurrogate(p []byte) bool {
	if len(p) < 6 || p[0] != '\\' || p[1] != 'u' {
		return false
	}
	v := hexVal(p[2])<<12 | hexVal(p[3])<<8 | hexVal(p[4])<<4 | hexVal(p[5])
	return v >= 0xDC00 && v <= 0xDFFF
}

// parseNumber validates a JSON number per RFC 8259.
func (s *scanner) parseNumber(i int) (int, error) {
	b := s.buf
	start := i
	if b[i] == '-' {
		i++
		if i >= len(b) {
			return start, s.err(start, "incomplete number")
		}
	}
	switch {
	case b[i] == '0':
		i++
	case b[i] >= '1' && b[i] <= '9':
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return start, s.err(i, "invalid number")
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return start, s.err(i, "invalid fraction")
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return start, s.err(i, "invalid exponent")
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i, nil
}

// Field looks up a top-level field by name. Returns the value span and true
// when present. An explicit null still counts as present.
func (r Result) Field(name string, buf []byte) (Span, bool) {
	for k := range r.Fields {
		f := &r.Fields[k]
		if string(buf[f.Key.Start:f.Key.End]) == name {
			return f.Value, true
		}
	}
	return Span{}, false
}

// Valid reports whether buf is one complete, well-formed JSON document. It
// uses the allocation-free validator (no spans, no heap) and is the cheapest
// yes/no path for framing code.
func Valid(buf []byte) error {
	return validateAll(buf)
}

// InspectSimple is a convenience wrapper for callers that do not reuse scratch
// slices (control-plane requests, tests). Hot paths should call Inspect with
// reused scratch to avoid allocations.
func InspectSimple(buf []byte) (Result, error) {
	res, _, _, err := Inspect(buf, nil, nil)
	return res, err
}

// KeyText returns the decoded-text-free raw key bytes for a field's key span.
func KeyText(buf []byte, sp Span) []byte { return buf[sp.Start:sp.End] }
