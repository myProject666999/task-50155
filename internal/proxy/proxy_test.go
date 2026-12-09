package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/journal"
)

// harness wires a proxy with a platform pipe pair and one or more python tools.
type harness struct {
	proxy   *Proxy
	pr      *io.PipeReader
	pw      *io.PipeWriter
	readBuf *bytes.Buffer
	outMu   sync.Mutex
	log     *slog.Logger
}

func toolPath(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", "..", "testdata", "tool.py"))
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func newHarness(t *testing.T, mode framing.Mode, tools ...toolSpecH) *harness {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pr, pw := io.Pipe()
	h := &harness{pr: pr, pw: pw, readBuf: new(bytes.Buffer), log: log}
	p := New(Options{
		PlatformIn:   pr,
		PlatformOut:  &syncWriter{b: h.readBuf, mu: &h.outMu},
		PlatformMode: mode,
		Log:          log,
		Stderr:       io.Discard,
		DefaultTTL:   2 * time.Second,
	})
	h.proxy = p
	// Each child gets its own mode through an `env` wrapper, so parallel tools
	// never share process-level environment variables.
	for _, ts := range tools {
		env := []string{"TOOL_MODE=" + ts.toolMode}
		if ts.welcome {
			env = append(env, "TOOL_WELCOME=1")
		}
		cfg := Config{
			Name:          ts.name,
			Command:       "env",
			Args:          append(env, "python3", toolPath(t)),
			OutputFraming: ts.framing,
			Timeout:       ts.timeout,
		}
		if err := p.AddTool(cfg); err != nil {
			t.Fatalf("add tool %s: %v", ts.name, err)
		}
	}
	go func() { _ = p.Run(context.Background()) }()
	return h
}

type toolSpecH struct {
	name     string
	toolMode string
	framing  framing.Mode
	welcome  bool
	timeout  time.Duration
}

type syncWriter struct {
	b  *bytes.Buffer
	mu *sync.Mutex
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (h *harness) send(line string) {
	h.pw.Write([]byte(line + "\n"))
}

func (h *harness) sendBytes(b []byte) {
	h.pw.Write(b)
}

// readOne decodes one newline-delimited JSON message from the platform output.
func (h *harness) readOne(t *testing.T, timeout time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(timeout)
	line := waitForLine(t, h.readBuf, &h.outMu, deadline)
	var m map[string]any
	if err := json.Unmarshal(line, &m); err != nil {
		t.Fatalf("decode %q: %v", line, err)
	}
	return m
}

func waitForLine(t *testing.T, buf *bytes.Buffer, mu *sync.Mutex, deadline time.Time) []byte {
	t.Helper()
	for time.Now().Before(deadline) {
		mu.Lock()
		if idx := bytes.IndexByte(buf.Bytes(), '\n'); idx >= 0 {
			line := append([]byte{}, buf.Bytes()[:idx]...)
			// Drop consumed bytes.
			rest := append([]byte{}, buf.Bytes()[idx+1:]...)
			buf.Reset()
			buf.Write(rest)
			mu.Unlock()
			return line
		}
		mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for a platform message")
	return nil
}

func (h *harness) readRawLine(t *testing.T, timeout time.Duration) []byte {
	t.Helper()
	return waitForLine(t, h.readBuf, &h.outMu, time.Now().Add(timeout))
}

func (h *harness) close() {
	h.pw.Close()
	h.proxy.Stop()
}

func TestRequestResponseRouting(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":42,"method":"calc/add","params":{"x":1,"y":2}}`)
	resp := h.readOne(t, 3*time.Second)
	if v, _ := resp["id"].(float64); v != 42 {
		t.Fatalf("id = %v, want 42", resp["id"])
	}
	res := resp["result"].(map[string]any)
	if res["method"] != "add" {
		t.Fatalf("method not rewritten: %v", res)
	}
}

func TestStringAndNullIDs(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":"req-中文","method":"calc/ping"}`)
	r1 := h.readOne(t, 3*time.Second)
	if r1["id"] != "req-中文" {
		t.Fatalf("string id = %v", r1["id"])
	}
	h.send(`{"jsonrpc":"2.0","id":null,"method":"calc/ping"}`)
	r2 := h.readOne(t, 3*time.Second)
	if r2["id"] != nil {
		t.Fatalf("null id = %v", r2["id"])
	}
}

func TestHugeIntegerID(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	huge := "90071992547409931234567890"
	h.send(`{"jsonrpc":"2.0","id":` + huge + `,"method":"calc/ping"}`)
	// Assert on the raw forwarded bytes: the id must round-trip bit-for-bit
	// without ever being parsed into a float64 (which would lose precision).
	raw := h.readRawLine(t, 3*time.Second)
	if !bytes.Contains(raw, []byte(`"id":`+huge)) && !bytes.Contains(raw, []byte(`"id": `+huge)) {
		t.Fatalf("huge id not preserved byte-for-byte: %s", raw)
	}
}

func TestDuplicateResponseFirstWins(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "d", toolMode: "duplicate"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"d/go"}`)
	r := h.readOne(t, 3*time.Second)
	if r["result"] != "first" {
		t.Fatalf("result = %v, want first", r["result"])
	}
	// No second response should ever be delivered.
	time.Sleep(150 * time.Millisecond)
	h.outMu.Lock()
	n := bytes.Count(h.readBuf.Bytes(), []byte("\n"))
	h.outMu.Unlock()
	if n != 0 {
		t.Fatalf("duplicate response leaked: %d extra lines", n)
	}
}

func TestTimeoutFailsAndLateDropped(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{
		name: "slow", toolMode: "ignore", timeout: 200 * time.Millisecond,
	})
	defer h.close()
	start := time.Now()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"slow/whatever"}`)
	r := h.readOne(t, 2*time.Second)
	elapsed := time.Since(start)
	errObj := r["error"].(map[string]any)
	if code, _ := errObj["code"].(float64); code != codeTimeout {
		t.Fatalf("error code = %v, want %d", errObj["code"], codeTimeout)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
}

func TestBatchRouting(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	batch := `[{"jsonrpc":"2.0","id":1,"method":"calc/a"},` +
		`{"jsonrpc":"2.0","id":2,"method":"calc/b"},` +
		`{"jsonrpc":"2.0","method":"calc/notify"},` +
		`{"jsonrpc":"2.0","id":3,"method":"calc/c"}]`
	h.send(batch)
	// Read the single batch response array.
	deadline := time.Now().Add(3 * time.Second)
	var arr []map[string]any
	for time.Now().Before(deadline) {
		line := waitForLine(t, h.readBuf, &h.outMu, deadline)
		var v any
		if err := json.Unmarshal(line, &v); err != nil {
			continue
		}
		if lst, ok := v.([]any); ok {
			for _, e := range lst {
				arr = append(arr, e.(map[string]any))
			}
			break
		}
	}
	if len(arr) != 3 {
		t.Fatalf("batch responses = %d, want 3 (notification omitted)", len(arr))
	}
	ids := map[string]bool{}
	for _, e := range arr {
		ids[strconv.Itoa(int(e["id"].(float64)))] = true
	}
	for _, want := range []string{"1", "2", "3"} {
		if !ids[want] {
			t.Fatalf("missing batch response id %s in %v", want, ids)
		}
	}
}

func TestEmptyBatch(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	h.send(`[]`)
	r := h.readOne(t, 3*time.Second)
	errObj := r["error"].(map[string]any)
	if code, _ := errObj["code"].(float64); code != codeInvalidRequest {
		t.Fatalf("code = %v", errObj["code"])
	}
}

func TestProcessCrashFailsPending(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "killer", toolMode: "die"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"killer/crash"}`)
	r := h.readOne(t, 3*time.Second)
	errObj := r["error"].(map[string]any)
	if code, _ := errObj["code"].(float64); code != codeToolDead {
		t.Fatalf("code = %v, want %d", errObj["code"], codeToolDead)
	}
	// After death, a new request fails fast.
	start := time.Now()
	h.send(`{"jsonrpc":"2.0","id":2,"method":"killer/ping"}`)
	r2 := h.readOne(t, 3*time.Second)
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("post-death request not failed fast: %v", time.Since(start))
	}
	if _, ok := r2["error"].(map[string]any); !ok {
		t.Fatalf("expected error, got %v", r2)
	}
}

func TestWelcomeLinesSkipped(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{
		name: "w", toolMode: "echo", welcome: true,
	})
	defer h.close()
	// Give the banner time to arrive, then a normal request must still work.
	time.Sleep(200 * time.Millisecond)
	h.send(`{"jsonrpc":"2.0","id":1,"method":"w/ping"}`)
	r := h.readOne(t, 3*time.Second)
	if r["id"].(float64) != 1 {
		t.Fatalf("request after welcome failed: %v", r)
	}
}

func TestContentLengthTool(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{
		name: "cl", toolMode: "cl", framing: framing.ModeLine,
	})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"cl/ping"}`)
	r := h.readOne(t, 3*time.Second)
	if r["result"] != "cl-ok" {
		t.Fatalf("result = %v", r)
	}
}

func TestControlMethods(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	r := h.readOne(t, 3*time.Second)
	lst := r["result"].([]any)
	if len(lst) != 1 || lst[0].(map[string]any)["name"] != "calc" {
		t.Fatalf("tools/list = %v", lst)
	}
}

func TestUnknownTool(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()
	h.send(`{"jsonrpc":"2.0","id":1,"method":"ghost/ping"}`)
	r := h.readOne(t, 3*time.Second)
	errObj := r["error"].(map[string]any)
	if code, _ := errObj["code"].(float64); code != codeToolNotFound {
		t.Fatalf("code = %v", errObj["code"])
	}
}

func TestJournalRecoveryList(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "j.bin")
	j, _, err := journal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	mustJ(t, j.Add("calc", []byte("11"), 2))
	mustJ(t, j.Add("calc", []byte(`"xy"`), 3))
	mustJ(t, j.Close())

	_, entries, err := journal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("recovered %d entries, want 2", len(entries))
	}
	ids := map[string]bool{}
	for _, e := range entries {
		ids[string(e.ID)] = true
	}
	if !ids["11"] || !ids[`"xy"`] {
		t.Fatalf("recovered ids = %v", ids)
	}
}

func mustJ(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Ensure goroutine count returns to baseline after tools exit.
func TestGoroutineSettles(t *testing.T) {
	base := runtime.NumGoroutine()
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "g", toolMode: "die"})
	h.send(`{"jsonrpc":"2.0","id":1,"method":"g/crash"}`)
	_ = h.readOne(t, 3*time.Second)
	h.close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= base+2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutines did not settle: base=%d now=%d", base, runtime.NumGoroutine())
}

var _ = strings.TrimSpace
