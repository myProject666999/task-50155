package framing

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"sync"
)

// Writer emits framed JSON-RPC messages. It is safe for concurrent use: all
// writes to one stream are serialized under an internal lock so frames from
// different goroutines can never interleave.
type Writer struct {
	mu   sync.Mutex
	w    io.Writer
	bw   *bufio.Writer
	mode Mode
}

// NewWriter creates a frame writer. mode selects line or Content-Length
// framing; ModeUnknown defaults to line framing.
func NewWriter(w io.Writer, mode Mode) *Writer {
	if mode == ModeUnknown {
		mode = ModeLine
	}
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, 64<<10)
	}
	return &Writer{w: w, bw: bw, mode: mode}
}

// Mode reports the writer's framing.
func (wr *Writer) Mode() Mode { return wr.mode }

// WriteFrame writes one complete message and flushes it so the peer does not
// wait inside a buffer behind a large unrelated transfer.
func (wr *Writer) WriteFrame(body []byte) error {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	if wr.mode == ModeContentLength {
		header := "Content-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n"
		if _, err := wr.bw.WriteString(header); err != nil {
			return err
		}
	} else {
		body = appendCRLF(body)
	}
	if _, err := wr.bw.Write(body); err != nil {
		return err
	}
	return wr.bw.Flush()
}

var crlf = []byte("\n")

func appendCRLF(body []byte) []byte {
	// Avoid mutating the caller's backing array.
	out := make([]byte, len(body)+1)
	copy(out, body)
	out[len(body)] = '\n'
	return out
}

// WriteFrameCL writes a message with explicit Content-Length framing
// regardless of the writer's default mode (used for tests / mixed peers).
func (wr *Writer) WriteFrameCL(body []byte) error {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	if _, err := fmt.Fprintf(wr.bw, "Content-Length: %d\r\n\r\n", len(body)); err != nil {
		return err
	}
	if _, err := wr.bw.Write(body); err != nil {
		return err
	}
	return wr.bw.Flush()
}
