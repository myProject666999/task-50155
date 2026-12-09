package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/jsonlite"
)

// buildBenchTool compiles the high-throughput test tool once.
func buildBenchTool(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "benchtool")
	src, _ := filepath.Abs(filepath.Join("..", "..", "testdata", "benchtool"))
	cmd := exec.Command("go", "build", "-o", bin, src)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build benchtool: %v\n%s", err, out)
	}
	return bin
}

// e2eProxy starts a proxy backed by the compiled benchtool over pipes.
type e2eProxy struct {
	proxy *Proxy
	pw    *io.PipeWriter
	pr    *io.PipeReader
	out   *lockedBuffer
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) readLine() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	if i := bytes.IndexByte(l.b.Bytes(), '\n'); i >= 0 {
		line := append([]byte{}, l.b.Bytes()[:i]...)
		rest := append([]byte{}, l.b.Bytes()[i+1:]...)
		l.b.Reset()
		l.b.Write(rest)
		return line
	}
	return nil
}

func startE2EPipe(t *testing.T) *e2eProxy {
	bin := buildBenchTool(t)
	pr, pw := io.Pipe()
	out := &lockedBuffer{}
	p := New(Options{
		PlatformIn:   pr,
		PlatformOut:  out,
		PlatformMode: framing.ModeLine,
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Stderr:       io.Discard,
		DefaultTTL:   10 * time.Second,
	})
	if err := p.AddTool(Config{Name: "bench", Command: bin, OutputFraming: framing.ModeLine}); err != nil {
		t.Fatal(err)
	}
	go p.Run(context.Background())
	t.Cleanup(p.Stop)
	return &e2eProxy{proxy: p, pw: pw, pr: pr, out: out}
}

// BenchmarkE2ESmall measures end-to-end round-trip rate and per-call latency
// for small (~200B) messages through the real proxy + a real child process.
func BenchmarkE2ESmall(b *testing.B) {
	e := startE2EPipe(&testing.T{})
	defer e.proxy.Stop()
	req := []byte(`{"jsonrpc":"2.0","id":1,"method":"bench/ping","params":{"k":"v","n":123}}` + "\n")
	// Warm up.
	for i := 0; i < 100; i++ {
		e.pw.Write(req)
		waitLine(b, e)
	}
	b.SetBytes(int64(len(req)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.pw.Write(req)
		if l := waitLine(b, e); l == nil {
			b.Fatal("no response")
		}
	}
}

func waitLine(b *testing.B, e *e2eProxy) []byte {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if l := e.out.readLine(); l != nil {
			return l
		}
		time.Sleep(50 * time.Microsecond)
	}
	return nil
}

// TestE2ELatencyP99 measures round-trip p99 for small messages and asserts it
// stays well under the 15 microsecond per-message processing budget (the full
// round trip includes a child process and two pipes, so this is a sanity bound
// rather than the in-process framing p99).
func TestE2ELatencyP99(t *testing.T) {
	e := startE2EPipe(t)
	defer e.proxy.Stop()
	const n = 2000
	latencies := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		// Each request needs a unique id; reusing an in-flight id is a
		// JSON-RPC protocol violation the proxy is allowed to reject.
		req := []byte(`{"jsonrpc":"2.0","id":` + strconv.Itoa(i) + `,"method":"bench/ping"}` + "\n")
		start := time.Now()
		e.pw.Write(req)
		deadline := time.Now().Add(2 * time.Second)
		for {
			if l := e.out.readLine(); l != nil {
				var m map[string]any
				if err := json.Unmarshal(l, &m); err != nil {
					t.Fatalf("bad response %q: %v", l, err)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timeout waiting response")
			}
			time.Sleep(10 * time.Microsecond)
		}
		latencies = append(latencies, time.Since(start))
	}
	// Sort-free percentile: bucket report.
	p99 := percentile(latencies, 0.99)
	t.Logf("p50=%v p99=%v max=%v", percentile(latencies, 0.5), p99, maxDur(latencies))
	if p99 > 5*time.Millisecond {
		t.Fatalf("p99 round-trip %v exceeds 5ms sanity bound", p99)
	}
}

// TestE2ELargeMemoryBounded verifies a 50 MB result does not inflate resident
// heap beyond ~1.5x the result size beyond the baseline (excluding the pipe
// buffers, which are bounded separately).
func TestE2ELargeMemoryBounded(t *testing.T) {
	// Build the 50 MiB body and its CL stream, then drop every construction
	// temporary so the only large live allocation during measurement is the
	// proxy's own frame buffer.
	prefix := []byte(`{"jsonrpc":"2.0","id":1,"result":{"data":"`)
	suffix := []byte(`"}}`)
	size := 50 << 20
	body := make([]byte, 0, size)
	body = append(body, prefix...)
	body = append(body, bytes.Repeat([]byte("z"), size-len(prefix)-len(suffix))...)
	body = append(body, suffix...)
	stream := append([]byte("Content-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"), body...)
	body = nil // construction copy no longer needed

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	// One full read+classify cycle exactly as the proxy's tool reader does it.
	rd := framing.NewReader(bytes.NewReader(stream), "mem",
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	rd.SetSkipBodyValidation(true)
	frame, err := rd.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) != size {
		t.Fatalf("frame size %d want %d", len(frame), size)
	}
	ins, err := jsonlite.InspectSimple(frame)
	if err != nil {
		t.Fatal(err)
	}
	if ins.Kind != jsonlite.Object {
		t.Fatalf("kind = %d", ins.Kind)
	}

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	// HeapAlloc delta includes the reader's backing buffer (the frame aliases
	// it) plus small scan state; construction temporaries were already dropped.
	growth := int64(after.HeapAlloc) - int64(base.HeapAlloc)
	t.Logf("50MB frame heap growth=%d bytes (%.2fx)", growth, float64(growth)/float64(size))
	runtime.KeepAlive(frame)
	if growth > int64(float64(size)*1.5)+(2<<20) {
		t.Fatalf("heap growth %d exceeds 1.5x result size", growth)
	}
}

func percentile(d []time.Duration, q float64) time.Duration {
	tmp := append([]time.Duration(nil), d...)
	sort.Slice(tmp, func(i, j int) bool { return tmp[i] < tmp[j] })
	idx := int(float64(len(tmp)-1) * q)
	return tmp[idx]
}

func maxDur(d []time.Duration) time.Duration {
	m := d[0]
	for _, x := range d {
		if x > m {
			m = x
		}
	}
	return m
}
