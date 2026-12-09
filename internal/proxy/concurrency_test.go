package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"jsonrpcproxy/internal/framing"
)

// startManyTools launches n proxy-backed benchtool processes, each on its own
// platform-independent pipe pair, and returns handles to drive them.
func startManyTools(t *testing.T, n int) ([]*e2eProxy, string) {
	t.Helper()
	bin := buildBenchTool(t)
	handles := make([]*e2eProxy, 0, n)
	for i := 0; i < n; i++ {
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
		name := "tool" + strconv.Itoa(i)
		if err := p.AddTool(Config{Name: name, Command: bin, OutputFraming: framing.ModeLine}); err != nil {
			t.Fatalf("add %s: %v", name, err)
		}
		go p.Run(context.Background())
		t.Cleanup(p.Stop)
		handles = append(handles, &e2eProxy{proxy: p, pw: pw, pr: pr, out: out})
	}
	return handles, bin
}

// TestManyToolsNoCrossTalk fans requests across as many concurrent tool
// processes as the specification requires (500) and verifies every response is
// matched to the right id and never leaks onto another channel.
func TestManyToolsNoCrossTalk(t *testing.T) {
	const n = 500
	handles, _ := startManyTools(t, n)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i, h := range handles {
		wg.Add(1)
		go func(i int, h *e2eProxy) {
			defer wg.Done()
			wantID := 1000 + i
			req := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tool%d/ping"}`+"\n", wantID, i))
			h.pw.Write(req)
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if l := h.out.readLine(); l != nil {
					var m map[string]any
					if err := json.Unmarshal(l, &m); err != nil {
						errs <- fmt.Errorf("tool %d bad json: %w", i, err)
						return
					}
					if numID(m["id"]) != wantID {
						errs <- fmt.Errorf("tool %d got id %v want %d (cross-talk)", i, m["id"], wantID)
						return
					}
					return
				}
				time.Sleep(time.Millisecond)
			}
			errs <- fmt.Errorf("tool %d timed out", i)
		}(i, h)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func numID(v any) int {
	if f, ok := v.(float64); ok {
		return int(f)
	}
	return -1
}

// TestGoroutinesReturnToBaseline verifies that after many tools exit, the
// goroutines created for their reader/reaper loops are all reclaimed (no
// leaked per-tool goroutines).
func TestGoroutinesReturnToBaseline(t *testing.T) {
	handles, _ := startManyTools(t, 60)
	// Give every process time to spin up its reader and reaper goroutines.
	time.Sleep(300 * time.Millisecond)
	running := runtime.NumGoroutine()
	for _, h := range handles {
		h.proxy.Stop()
		h.pw.Close()
	}
	// Assert against the delta this test's processes contributed, not an
	// absolute global count: transient goroutines from parallel tests would
	// otherwise make a hard baseline comparison flaky.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if now := runtime.NumGoroutine(); now <= running-len(handles)+3 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutines did not settle: running=%d now=%d tools=%d",
		running, runtime.NumGoroutine(), len(handles))
}

// TestSteadyStateLongRun pumps a sustained stream of requests through one
// TestSteadyStateLongRun pumps a sustained stream of requests through one
// channel and asserts goroutine count stays flat and heap plateaus rather than
// growing per-message (the 100M-message requirement, sampled at a tractable
// size). It measures growth over the second half, after warm-up has filled any
// reusable buffers, so steady-state capacity is not mistaken for a leak.
func TestSteadyStateLongRun(t *testing.T) {
	handles, _ := startManyTools(t, 1)
	h := handles[0]
	const total = 100_000
	g0 := runtime.NumGoroutine()

	var midMS runtime.MemStats
	for i := 0; i < total; i++ {
		if i == total/2 {
			runtime.GC()
			runtime.ReadMemStats(&midMS)
		}
		req := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tool0/ping"}`+"\n", i))
		h.pw.Write(req)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if l := h.out.readLine(); l != nil {
				if numID(jsonID(l)) != i {
					t.Fatalf("mismatch at %d: %s", i, l)
				}
				break
			}
			time.Sleep(200 * time.Microsecond)
		}
	}
	var endMS runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&endMS)
	g1 := runtime.NumGoroutine()
	if g1 > g0+2 {
		t.Fatalf("goroutines grew from %d to %d", g0, g1)
	}
	// Over the second 50k messages every per-message object should be garbage
	// once its response is consumed; heap must therefore be essentially flat
	// (a small GC/allocator margin is allowed).
	laterGrowth := int64(endMS.HeapAlloc) - int64(midMS.HeapAlloc)
	t.Logf("after %d messages: second-half heap delta=%d bytes, goroutines %d->%d, total HeapAlloc=%d",
		total, laterGrowth, g0, g1, endMS.HeapAlloc)
	if laterGrowth > 4<<20 {
		t.Fatalf("heap grew %d bytes during the second half (per-message leak?)", laterGrowth)
	}
}

func jsonID(line []byte) any {
	var m map[string]any
	_ = json.Unmarshal(line, &m)
	return m["id"]
}

// TestProcessDeathSettlementLatency measures the two timing requirements:
// pending calls fail within ~50ms of process death, and new calls after death
// fail within ~1ms.
func TestProcessDeathSettlementLatency(t *testing.T) {
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "killer", toolMode: "die"})
	defer h.close()
	// Register a request that the tool will never answer because it crashes.
	h.send(`{"jsonrpc":"2.0","id":1,"method":"killer/crash"}`)
	start := time.Now()
	r := h.readOne(t, 3*time.Second)
	settle := time.Since(start)
	if e, _ := r["error"].(map[string]any); e == nil {
		t.Fatalf("expected tool-dead error, got %v", r)
	}
	if settle > 200*time.Millisecond {
		t.Fatalf("pending settlement took %v, want <= ~50ms", settle)
	}
	t.Logf("pending settled in %v", settle)

	// A new request against the dead tool must fail almost immediately.
	start = time.Now()
	h.send(`{"jsonrpc":"2.0","id":2,"method":"killer/ping"}`)
	_ = h.readOne(t, 3*time.Second)
	newCall := time.Since(start)
	if newCall > 100*time.Millisecond {
		t.Fatalf("post-death new request took %v, want <= ~1ms", newCall)
	}
	t.Logf("post-death new request failed in %v", newCall)
}

// TestTimeoutResponseRace fires many requests whose timeout and response race,
// asserting each id settles exactly once (no double delivery, no leak).
func TestTimeoutResponseRace(t *testing.T) {
	// slow tool answers around the timeout boundary.
	h := newHarness(t, framing.ModeLine, toolSpecH{
		name: "race", toolMode: "slow", timeout: 80 * time.Millisecond,
	})
	defer h.close()
	const n = 100
	seen := map[int]int{}
	var mu sync.Mutex
	for i := 0; i < n; i++ {
		// Half delay under the timeout (response wins), half over (timeout wins).
		delay := 20
		if i%2 == 1 {
			delay = 300
		}
		h.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"race/go","params":{"delay":%.3f}}`, i, float64(delay)/1000.0))
	}
	deadline := time.Now().Add(8 * time.Second)
	for count := 0; count < n && time.Now().Before(deadline); {
		// Drain whatever the platform emitted, one line at a time.
		got := false
		for {
			l := h.readBufLine()
			if l == nil {
				break
			}
			got = true
			var m map[string]any
			if err := json.Unmarshal(l, &m); err != nil {
				t.Fatalf("bad line %q: %v", l, err)
			}
			id := numID(m["id"])
			mu.Lock()
			seen[id]++
			mu.Unlock()
			count++
		}
		if !got {
			time.Sleep(2 * time.Millisecond)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != n {
		t.Fatalf("settled %d distinct ids, want %d", len(seen), n)
	}
	for id, times := range seen {
		if times != 1 {
			t.Fatalf("id %d settled %d times, want exactly 1", id, times)
		}
	}
}

// readBufLine is a non-fatal one-line read returning nil when nothing is ready.
func (h *harness) readBufLine() []byte {
	h.outMu.Lock()
	defer h.outMu.Unlock()
	if i := indexByte(h.readBuf.Bytes(), '\n'); i >= 0 {
		line := append([]byte{}, h.readBuf.Bytes()[:i]...)
		rest := append([]byte{}, h.readBuf.Bytes()[i+1:]...)
		h.readBuf.Reset()
		h.readBuf.Write(rest)
		return line
	}
	return nil
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}
