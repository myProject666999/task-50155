package framing

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"math/rand"
	"strconv"
	"strings"
	"testing"
)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// segmentedReader returns data in randomized chunk boundaries.
type segmentedReader struct {
	data []byte
	pos  int
	rng  *rand.Rand
}

func (s *segmentedReader) Read(p []byte) (int, error) {
	if s.pos >= len(s.data) {
		return 0, io.EOF
	}
	max := len(p)
	if max > 8 {
		max = 8
	}
	n := 1 + s.rng.Intn(max)
	if n > len(s.data)-s.pos {
		n = len(s.data) - s.pos
	}
	copy(p, s.data[s.pos:s.pos+n])
	s.pos += n
	if s.pos >= len(s.data) {
		// Deliver the final chunk in this same call, EOF on the next one.
		return n, nil
	}
	return n, nil
}

func readAll(rd *Reader) ([][]byte, []error) {
	var frames [][]byte
	var errs []error
	for {
		f, err := rd.ReadFrame()
		if errors.Is(err, io.EOF) {
			return frames, errs
		}
		if err != nil {
			errs = append(errs, err)
			if errors.Is(err, ErrStreamDead) {
				return frames, errs
			}
			continue
		}
		cp := append([]byte{}, f...)
		frames = append(frames, cp)
	}
}

func mustReadAll(t *testing.T, rd *Reader) ([][]byte, []error) {
	t.Helper()
	return readAll(rd)
}

func TestLineFramingSegmented(t *testing.T) {
	msgs := []string{
		`{"jsonrpc":"2.0","id":1}`,
		`{"jsonrpc":"2.0","id":"二","result":"中文😀"}`,
		`{"jsonrpc":"2.0","id":3}`,
	}
	stream := strings.Join(msgs, "\n") + "\n"
	rng := rand.New(rand.NewSource(1))
	rd := NewReader(&segmentedReader{data: []byte(stream), rng: rng}, "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if len(frames) != len(msgs) {
		t.Fatalf("got %d frames, want %d", len(frames), len(msgs))
	}
	for i, m := range msgs {
		if string(frames[i]) != m {
			t.Fatalf("frame %d = %q, want %q", i, frames[i], m)
		}
	}
	if rd.Mode() != ModeLine {
		t.Fatalf("mode = %v", rd.Mode())
	}
}

func TestCRLFTerminatedLines(t *testing.T) {
	stream := "welcome\r\n{\"id\":1}\r\n{\"id\":2}\r\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 {
		t.Fatalf("errs: %v", errs)
	}
	if len(frames) != 2 || string(frames[0]) != `{"id":1}` || string(frames[1]) != `{"id":2}` {
		t.Fatalf("bad frames: %q", frames)
	}
	if rd.Stats().WelcomeLines != 1 {
		t.Fatalf("welcome = %d", rd.Stats().WelcomeLines)
	}
}

func TestContentLengthFramingSegmented(t *testing.T) {
	msgs := []string{
		`{"jsonrpc":"2.0","id":1}`,
		`{"jsonrpc":"2.0","id":"二","result":"中文😀 emoji 🎉"}`,
		`{"id":[1,2,3]}`,
	}
	var stream bytes.Buffer
	for _, m := range msgs {
		stream.WriteString("Content-Length: ")
		stream.WriteString(strconv.Itoa(len(m)))
		stream.WriteString("\r\n\r\n")
		stream.WriteString(m)
	}
	rng := rand.New(rand.NewSource(7))
	rd := NewReader(&segmentedReader{data: stream.Bytes(), rng: rng}, "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 {
		t.Fatalf("errs: %v", errs)
	}
	if len(frames) != len(msgs) {
		t.Fatalf("frames = %d, want %d", len(frames), len(msgs))
	}
	for i, m := range msgs {
		if string(frames[i]) != m {
			t.Fatalf("frame %d = %q, want %q", i, frames[i], m)
		}
	}
	if rd.Mode() != ModeContentLength {
		t.Fatalf("mode = %v", rd.Mode())
	}
}

func TestContentLengthCaseInsensitiveAndLF(t *testing.T) {
	body := `{"id":1}`
	stream := "content-length: " + strconv.Itoa(len(body)) + "\n\n" + body
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 1 {
		t.Fatalf("frames=%v errs=%v", frames, errs)
	}
}

func TestMixedHeaders(t *testing.T) {
	body := `{"id":1}`
	stream := "Content-Type: application/vscode-jsonrpc\r\nCONTENT-LENGTH: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 1 || string(frames[0]) != body {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
}

func TestWelcomeLinesThenMessages(t *testing.T) {
	stream := "Tool v1.2 starting...\nCopyright (c) Acme\n\n{\"id\":1}\n{\"id\":2}\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 2 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
	// Only the two non-empty banner lines count; the blank separator is noise.
	if got := rd.Stats().WelcomeLines; got != 2 {
		t.Fatalf("welcome lines = %d, want 2", got)
	}
}

func TestWelcomeThenContentLength(t *testing.T) {
	body := `{"id":1}`
	stream := "hello tool\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 1 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
	if rd.Mode() != ModeContentLength {
		t.Fatalf("mode=%v", rd.Mode())
	}
	if rd.Stats().WelcomeLines != 1 {
		t.Fatalf("welcome=%d", rd.Stats().WelcomeLines)
	}
}

func TestMissingContentLength(t *testing.T) {
	stream := "Content-Type: application/json\r\n\r\n{\"id\":1}\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	// The malformed header block is treated as welcome noise; the JSON line
	// then commits line framing and delivers one frame.
	if len(frames) != 1 || string(frames[0]) != `{"id":1}` {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
}

func TestNonNumericLength(t *testing.T) {
	body := `{"id":1}`
	stream := "Content-Length: abc\r\n\r\n" + body + "\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(frames) != 1 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
}

func TestDuplicateContentLength(t *testing.T) {
	body := `{"id":1}`
	// Agreeing duplicates: accepted and counted.
	stream := "Content-Length: " + strconv.Itoa(len(body)) + "\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 1 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
	if rd.Stats().DuplicateCL == 0 {
		t.Fatal("duplicate not counted")
	}
	// Conflicting duplicates: rejected, stream recovers.
	stream2 := "Content-Length: 10\r\nContent-Length: 11\r\n\r\n" + body + "\n"
	rd2 := NewReader(bytes.NewReader([]byte(stream2)), "t", discardLog())
	_, errs2 := mustReadAll(t, rd2)
	if len(errs2) == 0 {
		t.Fatal("conflicting Content-Length should error")
	}
}

func TestBodyExactly64MiB(t *testing.T) {
	// Build a valid JSON string body of exactly MaxBody bytes:
	// {"p":"<n chars>"} with n chosen so the total equals MaxBody.
	prefix := []byte(`{"p":"`)
	suffix := []byte(`"}`)
	n := MaxBody - len(prefix) - len(suffix)
	body := make([]byte, 0, MaxBody)
	body = append(body, prefix...)
	body = append(body, bytes.Repeat([]byte("a"), n)...)
	body = append(body, suffix...)
	if len(body) != MaxBody {
		t.Fatalf("body size %d", len(body))
	}
	stream := append([]byte("Content-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"), body...)
	rd := NewReader(bytes.NewReader(stream), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 {
		t.Fatalf("errs: %v", errs)
	}
	if len(frames) != 1 || len(frames[0]) != MaxBody {
		t.Fatalf("frame len = %d", len(frames))
	}
}

func TestBodyOneOver64MiB(t *testing.T) {
	declared := MaxBody + 1
	body := bytes.Repeat([]byte("x"), declared)
	stream := append([]byte("Content-Length: "+strconv.Itoa(declared)+"\r\n\r\n"), body...)
	rd := NewReader(bytes.NewReader(stream), "t", discardLog())
	_, errs := mustReadAll(t, rd)
	if len(errs) == 0 {
		t.Fatal("oversize body must be reported")
	}
	var fe *FrameError
	if !errors.As(errs[0], &fe) {
		t.Fatalf("want FrameError, got %T", errs[0])
	}
	if rd.Stats().Oversize == 0 {
		t.Fatal("oversize not counted")
	}
}

func TestTruncatedBody(t *testing.T) {
	stream := "Content-Length: 100\r\n\r\n{\"id\":1}"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	_, errs := mustReadAll(t, rd)
	if len(errs) == 0 {
		t.Fatal("truncated body must error")
	}
}

func TestRecoveryAfterBadFrame(t *testing.T) {
	// Line mode: garbage line is reported, subsequent good frame still works.
	stream := "{\"id\":1}\nthis is not json\n{\"id\":2}\n"
	rd := NewReader(bytes.NewReader([]byte(stream)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 1 {
		t.Fatalf("errs = %v", errs)
	}
	if len(frames) != 2 || string(frames[0]) != `{"id":1}` || string(frames[1]) != `{"id":2}` {
		t.Fatalf("frames = %q", frames)
	}
}

func TestCLRecoveryAfterBadHeader(t *testing.T) {
	good1 := `{"id":1}`
	good2 := `{"id":2}`
	var stream bytes.Buffer
	stream.WriteString("Content-Length: " + strconv.Itoa(len(good1)) + "\r\n\r\n" + good1)
	stream.WriteString("garbage-header-no-colon\r\n\r\n")
	stream.WriteString("Content-Length: " + strconv.Itoa(len(good2)) + "\r\n\r\n" + good2)
	rd := NewReader(bytes.NewReader(stream.Bytes()), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(frames) != 2 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
	if string(frames[0]) != good1 || string(frames[1]) != good2 {
		t.Fatalf("frames=%q", frames)
	}
}

func TestSegmentationEquivalence(t *testing.T) {
	// The frame sequence must be identical regardless of chunk boundaries:
	// run the same stream through many random segmentations and compare.
	msgs := []string{
		`{"a":1}`, `{"b":"中文"}`, `{"c":[1,2,3]}`, `{"d":null}`, `{"e":true}`,
	}
	// Each framing is run through many random segmentations; the decoded
	// frame sequence must be identical at every seed.
	var lineStream, clStream bytes.Buffer
	for _, m := range msgs {
		lineStream.WriteString(m + "\n")
		clStream.WriteString("Content-Length: " + strconv.Itoa(len(m)) + "\r\n\r\n" + m)
	}
	var ref [][]byte
	for seed := int64(0); seed < 30; seed++ {
		got := runWithSeed(lineStream.Bytes(), seed)
		if ref == nil {
			ref = got
		} else if !equalFrames(ref, got) {
			t.Fatalf("line segmentation mismatch at seed %d", seed)
		}
		gotCL := runWithSeed(clStream.Bytes(), seed)
		if !equalFrames(ref, gotCL) {
			t.Fatalf("CL segmentation mismatch at seed %d", seed)
		}
	}
}

func runWithSeed(stream []byte, seed int64) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	rd := NewReader(&segmentedReader{data: stream, rng: rng}, "t", discardLog())
	frames, _ := readAll(rd)
	return frames
}

func equalFrames(a, b [][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func TestNoFinalNewline(t *testing.T) {
	rd := NewReader(bytes.NewReader([]byte(`{"id":1}`)), "t", discardLog())
	frames, errs := mustReadAll(t, rd)
	if len(errs) != 0 || len(frames) != 1 {
		t.Fatalf("frames=%q errs=%v", frames, errs)
	}
}
