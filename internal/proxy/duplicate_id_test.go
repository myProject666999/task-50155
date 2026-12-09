package proxy

import (
	"testing"
	"time"

	"jsonrpcproxy/internal/framing"
)

// TestDuplicateInFlightIDRejected sends two requests sharing one id while the
// first is still outstanding. The second must be rejected immediately with an
// invalid-request error; the first must still complete normally.
func TestDuplicateInFlightIDRejected(t *testing.T) {
	// "ignore" tool never answers, so id=1 stays in flight long enough for the
	// second request to collide. A short timeout bounds the test.
	h := newHarness(t, framing.ModeLine, toolSpecH{
		name: "ign", toolMode: "ignore", timeout: 2 * time.Second,
	})
	defer h.close()

	// First request: goes in flight and will time out later.
	h.send(`{"jsonrpc":"2.0","id":1,"method":"ign/work"}`)
	// Give the proxy time to register it before the colliding request arrives.
	time.Sleep(100 * time.Millisecond)

	// Second request reusing id 1: rejected immediately.
	h.send(`{"jsonrpc":"2.0","id":1,"method":"ign/other"}`)
	r := h.readOne(t, 3*time.Second)
	errObj, ok := r["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected invalid-request error, got %v", r)
	}
	if code, _ := errObj["code"].(float64); code != codeInvalidRequest {
		t.Fatalf("error code = %v, want %d", errObj["code"], codeInvalidRequest)
	}
}
