package framing

import (
	"bytes"
	"io"
	"log/slog"
	"testing"
)

// repeatReader serves the same frame stream forever without reallocating.
type repeatReader struct {
	data []byte
	pos  int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		r.pos = 0
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// BenchmarkLineSmall measures small (~200B) line-framed message throughput and
// per-message latency. Target: >= 600k msg/s, p99 processing < 15us.
func BenchmarkLineSmall(b *testing.B) {
	msg := []byte(`{"jsonrpc":"2.0","id":42,"method":"calc/add","params":{"a":1,"b":2,"s":"中文😀","f":[1,2,3]}}`)
	stream := make([]byte, 0, len(msg)+1)
	stream = append(stream, msg...)
	stream = append(stream, '\n')
	rd := NewReader(&repeatReader{data: stream}, "bench", quietLog())
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		f, err := rd.ReadFrame()
		if err != nil {
			b.Fatal(err)
		}
		if len(f) != len(msg) {
			b.Fatalf("frame len %d", len(f))
		}
	}
}

// BenchmarkCLLarge measures Content-Length large-message throughput.
// Target: >= 400 MB/s on one core.
func BenchmarkCLLarge(b *testing.B) {
	prefix := []byte(`{"jsonrpc":"2.0","id":1,"result":{"data":"`)
	suffix := []byte(`"}}`)
	body := bytes.Repeat([]byte("z"), 50<<20-len(prefix)-len(suffix))
	msg := append(append(append([]byte{}, prefix...), body...), suffix...)
	var stream bytes.Buffer
	stream.WriteString("Content-Length: ")
	stream.WriteString(itoaB(len(msg)))
	stream.WriteString("\r\n\r\n")
	stream.Write(msg)
	raw := stream.Bytes()
	rd := NewReader(&repeatReader{data: raw}, "bench", quietLog())
	rd.SetSkipBodyValidation(true)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		f, err := rd.ReadFrame()
		if err != nil {
			b.Fatal(err)
		}
		if len(f) != len(msg) {
			b.Fatalf("frame len %d want %d", len(f), len(msg))
		}
	}
}

// BenchmarkLineLarge measures line-framed large-message throughput.
// Target: >= 200 MB/s.
func BenchmarkLineLarge(b *testing.B) {
	prefix := []byte(`{"jsonrpc":"2.0","id":1,"result":{"data":"`)
	suffix := []byte(`"}}`)
	body := bytes.Repeat([]byte("z"), 50<<20-len(prefix)-len(suffix))
	msg := append(append(append([]byte{}, prefix...), body...), suffix...)
	stream := make([]byte, 0, len(msg)+1)
	stream = append(stream, msg...)
	stream = append(stream, '\n')
	rd := NewReader(&repeatReader{data: stream}, "bench", quietLog())
	rd.SetSkipBodyValidation(true)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		f, err := rd.ReadFrame()
		if err != nil {
			b.Fatal(err)
		}
		if len(f) != len(msg) {
			b.Fatalf("frame len %d", len(f))
		}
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
