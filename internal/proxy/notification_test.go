package proxy

import (
	"encoding/json"
	"testing"
	"time"

	"jsonrpcproxy/internal/framing"
)

// TestNotificationForwarding verifies a platform notification is forwarded to
// the tool without generating a response, and a tool-initiated notification is
// wrapped and delivered back to the platform.
func TestNotificationForwarding(t *testing.T) {
	// The echo tool emits a tool/event notification when it receives an
	// event/emit notification (see testdata/tool.py).
	h := newHarness(t, framing.ModeLine, toolSpecH{name: "echo", toolMode: "echo"})
	defer h.close()

	// A notification has no id: the platform must get nothing in direct reply.
	h.send(`{"jsonrpc":"2.0","method":"echo/event/emit","params":{"n":7}}`)

	// The tool's handler turns it into a tool/event notification the proxy
	// wraps and forwards.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		line := h.readBufLine()
		if line == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			t.Fatalf("bad notification %q: %v", line, err)
		}
		if method, ok := m["method"].(string); ok && method == "echo/event" {
			params, _ := m["params"].(map[string]any)
			if params["tool"] != "echo" {
				t.Fatalf("wrapped notification missing tool: %v", params)
			}
			if _, hasID := m["id"]; hasID {
				t.Fatalf("notification must not carry an id: %v", m)
			}
			return
		}
	}
	t.Fatal("did not receive forwarded tool notification")
}
