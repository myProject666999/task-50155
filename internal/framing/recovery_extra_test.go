package framing

import (
	"bytes"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// endlessBanner serves a large number of non-JSON welcome lines followed by one
// real JSON message, modeling a tool that prints a long banner at startup. It
// honors the Read contract by never returning more bytes than len(p).
type endlessBanner struct {
	data []byte
	pos  int
}

func (e *endlessBanner) Read(p []byte) (int, error) {
	if e.pos >= len(e.data) {
		return 0, io.EOF
	}
	n := copy(p, e.data[e.pos:])
	e.pos += n
	return n, nil
}

// TestEndlessWelcomeDoesNotWedge verifies a long, still-finite banner is fully
// skipped and the first JSON frame is still delivered, with the banner counted
// rather than blocking the channel.
func TestEndlessWelcomeDoesNotWedge(t *testing.T) {
	const bannerLines = 100000
	var stream strings.Builder
	for i := 0; i < bannerLines; i++ {
		stream.WriteString("welcome line number ...\n")
	}
	stream.WriteString(`{"id":1}` + "\n")
	rd := NewReader(&endlessBanner{data: []byte(stream.String())}, "t",
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if len(frames) != 1 || string(frames[0]) != `{"id":1}` {
		t.Fatalf("frames = %q", frames)
	}
	if got := rd.Stats().WelcomeLines; got != bannerLines {
		t.Fatalf("welcome lines = %d, want %d", got, bannerLines)
	}
}

// TestLineMaxBoundary verifies a line at exactly MaxBody is accepted and one
// byte over is rejected and recovered from (line framing).
func TestLineMaxBoundary(t *testing.T) {
	// A valid JSON string whose total line length is exactly MaxBody.
	prefix := `{"s":"`
	suffix := `"}`
	n := MaxBody - len(prefix) - len(suffix)
	atLimit := prefix + strings.Repeat("a", n) + suffix
	if len(atLimit) != MaxBody {
		t.Fatalf("test setup: len %d", len(atLimit))
	}
	over := prefix + strings.Repeat("a", n+1) + suffix
	stream := atLimit + "\n" + over + "\n" + `{"id":2}` + "\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(frames) != 2 {
		t.Fatalf("frames=%d errs=%v", len(frames), errs)
	}
	if len(frames[0]) != MaxBody {
		t.Fatalf("first frame len = %d, want %d", len(frames[0]), MaxBody)
	}
	if string(frames[1]) != `{"id":2}` {
		t.Fatalf("recovery frame = %q", frames[1])
	}
	if rd.Stats().Oversize == 0 {
		t.Fatal("oversize line not counted")
	}
}
