package jsonlite

import (
	"bytes"
	"testing"
)

var sinkResult Result

func BenchmarkInspectSmall(b *testing.B) {
	// Representative ~200-byte request.
	msg := []byte(`{"jsonrpc":"2.0","id":42,"method":"calculator/add","params":{"a":1,"b":2,"label":"demo","flags":[true,false,null],"nested":{"x":"y"}}}`)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	var fields []Field
	var spans []Span
	for i := 0; i < b.N; i++ {
		r, f, s, err := Inspect(msg, fields[:0], spans[:0])
		if err != nil {
			b.Fatal(err)
		}
		fields, spans = f, s
		sinkResult = r
	}
}

func BenchmarkValidSmall(b *testing.B) {
	msg := []byte(`{"jsonrpc":"2.0","id":42,"method":"calculator/add","params":{"a":1,"b":2,"label":"demo","flags":[true,false,null],"nested":{"x":"y"}}}`)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := Valid(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInspectLarge(b *testing.B) {
	// 50 MiB result-like document: one big string field.
	prefix := []byte(`{"jsonrpc":"2.0","id":1,"result":{"data":"`)
	suffix := []byte(`"}}`)
	body := bytes.Repeat([]byte("z"), 50<<20-len(prefix)-len(suffix))
	msg := append(append(append([]byte{}, prefix...), body...), suffix...)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	var fields []Field
	var spans []Span
	for i := 0; i < b.N; i++ {
		r, f, s, err := Inspect(msg, fields[:0], spans[:0])
		if err != nil {
			b.Fatal(err)
		}
		fields, spans = f, s
		sinkResult = r
	}
}

func BenchmarkInspectBatch(b *testing.B) {
	// Batch of small requests.
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i := 0; i < 1000; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(`{"jsonrpc":"2.0","id":`)
		buf.WriteString(itoaB(i))
		buf.WriteString(`,"method":"t/m","params":{"k":"v"}}`)
	}
	buf.WriteByte(']')
	msg := buf.Bytes()
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	var fields []Field
	var spans []Span
	for i := 0; i < b.N; i++ {
		r, f, s, err := Inspect(msg, fields[:0], spans[:0])
		if err != nil {
			b.Fatal(err)
		}
		fields, spans = f, s
		sinkResult = r
	}
}

func itoaB(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
