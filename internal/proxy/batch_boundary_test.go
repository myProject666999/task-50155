package proxy

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestBatchMaxSizeAccepted sends exactly MaxBatch notification elements in one
// batch. Notifications need no responses, so the whole batch is accepted and
// forwarded without assembling a reply (no per-element round trip).
func TestBatchMaxSizeAccepted(t *testing.T) {
	h := newHarness(t, 1 /*line*/, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()

	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < MaxBatch; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"jsonrpc":"2.0","method":"calc/notify","params":{"i":`)
		b.WriteString(strconv.Itoa(i))
		b.WriteString(`}}`)
	}
	b.WriteByte(']')
	h.send(b.String())

	// All-notification batches produce no reply; the requirement is simply
	// that the proxy does not reject them or wedge. Send a follow-up request
	// and confirm the channel still answers promptly.
	h.send(`{"jsonrpc":"2.0","id":1,"method":"calc/ping"}`)
	r := h.readOne(t, 5*time.Second)
	if v, _ := r["id"].(float64); v != 1 {
		t.Fatalf("channel did not recover after max-size batch: %v", r)
	}
}

// TestBatchOverLimitRejected verifies one element beyond the cap is refused
// with the dedicated oversize-batch error rather than consuming unbounded
// resources.
func TestBatchOverLimitRejected(t *testing.T) {
	h := newHarness(t, 1, toolSpecH{name: "calc", toolMode: "echo"})
	defer h.close()

	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < MaxBatch+1; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"jsonrpc":"2.0","id":`)
		b.WriteString(strconv.Itoa(i))
		b.WriteString(`,"method":"calc/ping"}`)
	}
	b.WriteByte(']')
	h.send(b.String())

	r := h.readOne(t, 5*time.Second)
	errObj, ok := r["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected error response, got %v", r)
	}
	if code, _ := errObj["code"].(float64); code != codeOversizeBatch {
		t.Fatalf("error code = %v, want %d", errObj["code"], codeOversizeBatch)
	}
}
