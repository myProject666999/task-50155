// Package framing reads and writes the two JSON-RPC byte stream framings used
// by tool processes:
//
//   - Line framing: one JSON message per line, terminated by '\n' (an optional
//     leading '\r' is tolerated).
//   - Content-Length framing (LSP-style): RFC 822-like header lines, at least
//     a Content-Length field (bytes, case-insensitive name, CRLF or LF), a
//     blank line, then exactly that many body bytes.
//
// The reader auto-detects the framing from the first frame. Non-JSON welcome
// lines emitted by a tool at startup are skipped and counted. Malformed input
// is reported as *FrameError with a defined recovery strategy so a stream can
// never wedge permanently.
package framing

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"

	"jsonrpcproxy/internal/jsonlite"
)

// MaxBody is the largest accepted message body / line: exactly 64 MiB.
// A body of exactly this size is accepted; one byte more is rejected.
const MaxBody = 64 << 20

// drainCeiling bounds read-and-discard recovery for over-cap declared lengths.
// Beyond this the declared length cannot be trusted and the channel is marked
// dead rather than buffering huge amounts of attacker-controlled data.
const drainCeiling = 1 << 30

const (
	startSize = 4096
	// readChunk is how far beyond the current data a line read asks for, so
	// long lines arrive in a handful of large reads instead of one per byte.
	readChunk = 64 << 10
)

// growTarget returns a capacity >= need given the current cap. It doubles at
// every level so a large frame causes only a few reallocations; the peak for
// a 50 MiB frame is 64 MiB (1.28x), within the 1.5x memory budget.
func growTarget(capNow, need int) int {
	target := capNow
	if target == 0 {
		target = startSize
	}
	for target < need {
		target *= 2
	}
	return target
}

// Mode is the detected stream framing.
type Mode uint8

const (
	ModeUnknown Mode = iota
	ModeLine
	ModeContentLength
)

func (m Mode) String() string {
	switch m {
	case ModeLine:
		return "line"
	case ModeContentLength:
		return "content-length"
	default:
		return "unknown"
	}
}

// Stats counters for a reader's lifetime.
type Stats struct {
	Mode         Mode
	Messages     uint64 // complete, well-formed frames delivered
	WelcomeLines uint64 // non-JSON lines skipped before the first frame
	FrameErrors  uint64 // framing/JSON violations reported
	BytesIn      uint64 // bytes consumed from the underlying reader
	Oversize     uint64 // rejected declarations/lines above MaxBody
	DuplicateCL  uint64 // repeated Content-Length headers seen
}

// FrameError describes a recoverable framing violation.
type FrameError struct {
	Phase  string // "header" | "body" | "line" | "json"
	Reason string
	Offset int // byte offset within the stream, best effort
}

func (e *FrameError) Error() string {
	return fmt.Sprintf("framing error in %s at offset %d: %s", e.Phase, e.Offset, e.Reason)
}

// ErrStreamDead is returned after a violation from which automatic recovery is
// impossible (e.g. an absurdly large declared length).
var ErrStreamDead = errors.New("framing: stream marked dead after unrecoverable violation")

// Reader pulls framed messages from an underlying byte stream. The same Reader
// transparently handles arbitrary pipe segmentation: frame boundaries are
// decided solely by the framing rules, never by Read() boundaries.
type Reader struct {
	r    io.Reader
	log  *slog.Logger
	name string

	buf  []byte
	rpos int // first unconsumed byte in buf
	end  int // buffered data length

	mode   Mode
	stats  Stats
	dead   bool
	offset int // total bytes consumed, for error offsets

	// skipBodyValidation, when set, makes the reader only delimit frames
	// without fully validating each body. The proxy enables this because it
	// validates every message itself while classifying it; doing both would
	// scan large payloads twice and halve throughput.
	skipBodyValidation bool
}

// NewReader creates a frame reader. name is used only in log lines.
func NewReader(r io.Reader, name string, log *slog.Logger) *Reader {
	if log == nil {
		log = slog.Default()
	}
	return &Reader{r: r, log: log, name: name}
}

// SetSkipBodyValidation toggles full per-body JSON validation. When enabled
// the reader still guarantees correct framing and size limits; the caller is
// responsible for validating message contents (the proxy does so once).
func (rd *Reader) SetSkipBodyValidation(skip bool) { rd.skipBodyValidation = skip }

// Mode returns the framing detected for this stream.
func (rd *Reader) Mode() Mode { return rd.mode }

// Stats returns a snapshot of the reader's counters.
func (rd *Reader) Stats() Stats { return rd.stats }

// ensure makes sure at least n bytes are available after rpos, growing the
// buffer by doubling so a 50 MiB frame peaks at a 64 MiB allocation (1.28x),
// within the 1.5x memory budget.
//
// Buffer invariant on return: rd.buf[:rd.end] is the unconsumed data starting
// at rd.rpos == 0, and len(rd.buf) == cap(rd.buf) so the tail is writable.
func (rd *Reader) ensure(n int) error {
	available := rd.end - rd.rpos
	if available >= n {
		return nil
	}
	// Move unconsumed data to the front, reclaiming the consumed prefix.
	if rd.rpos == rd.end {
		// Everything buffered was consumed: reset both cursors so the whole
		// backing array is writable again.
		rd.rpos = 0
		rd.end = 0
	} else if rd.rpos > 0 {
		copy(rd.buf, rd.buf[rd.rpos:rd.end])
		rd.end -= rd.rpos
		rd.rpos = 0
	}
	// After compaction, rd.end is the live byte count and the tail
	// buf[rd.end:] is free. Grow the backing array if that tail is too small.
	if cap(rd.buf) < n {
		target := growTarget(cap(rd.buf), n)
		grown := make([]byte, target)
		copy(grown, rd.buf[:rd.end]) // only the live data is copied
		rd.buf = grown
	}
	// Expose the full backing array for subsequent reads.
	rd.buf = rd.buf[:cap(rd.buf)]
	for rd.end-rd.rpos < n {
		got, err := rd.r.Read(rd.buf[rd.end:])
		rd.end += got
		rd.stats.BytesIn += uint64(got)
		rd.offset += got
		// Re-check after every read: the request may already be satisfied.
		if rd.end-rd.rpos >= n {
			return nil
		}
		if err != nil {
			// Need more data but the stream ended: truncated. EOF with a full
			// buffer never reaches here because of the check above.
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if got == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}

// readSome makes room for at least hint bytes and performs one underlying
// read, returning as soon as any new data arrives (or the stream ends).
// Unlike ensure it never insists on filling the hint, which is exactly what
// line framing needs: pull a chunk, then look for a newline in it.
//
// Compaction happens only when the write tail is actually exhausted, so a long
// line assembled from many reads is appended in place rather than copied on
// every read (which would be quadratic).
func (rd *Reader) readSome(hint int) error {
	// Reclaim the consumed prefix in place if the write tail is full.
	if rd.end >= cap(rd.buf) && rd.rpos > 0 {
		copy(rd.buf, rd.buf[rd.rpos:rd.end])
		rd.end -= rd.rpos
		rd.rpos = 0
	}
	// Grow if there is still not enough tail after compaction. This copies the
	// live data once per growth step, never once per read.
	if cap(rd.buf)-rd.end < 1 {
		target := growTarget(cap(rd.buf), hint)
		grown := make([]byte, target)
		copy(grown, rd.buf[:rd.end])
		rd.buf = grown
	}
	rd.buf = rd.buf[:cap(rd.buf)]
	got, err := rd.r.Read(rd.buf[rd.end:])
	rd.end += got
	rd.stats.BytesIn += uint64(got)
	rd.offset += got
	if got > 0 {
		return nil
	}
	if errors.Is(err, io.EOF) {
		if rd.end > rd.rpos {
			// Data remains buffered; the caller returns it as the final line.
			return io.ErrUnexpectedEOF
		}
		return io.EOF
	}
	if err != nil {
		return err
	}
	// (0, nil): a transient no-data read. The caller retries; do not treat it
	// as fatal. io.Pipe normally blocks here, but defensive readers may not.
	return nil
}

// readLine returns the next line without its terminator ("\n" and optional
// preceding "\r"). The returned slice aliases the internal buffer and is
// invalidated by the next reader call. io.EOF means a clean end with no data.
func (rd *Reader) readLine() ([]byte, error) {
	for {
		if idx := bytes.IndexByte(rd.buf[rd.rpos:rd.end], '\n'); idx >= 0 {
			end := rd.rpos + idx
			// Enforce the size cap even when the terminator has already
			// arrived: otherwise an oversize line fully present in the buffer
			// would be returned before the growth guard ever runs.
			if idx > MaxBody {
				rd.rpos = end + 1 // consume the whole offending line
				rd.stats.FrameErrors++
				rd.stats.Oversize++
				return nil, &FrameError{Phase: "line", Reason: "line exceeds 64 MiB limit", Offset: rd.offset}
			}
			line := rd.buf[rd.rpos:end]
			// Strip a single trailing CR so CRLF and LF endings behave alike;
			// a line that was only "\r" then normalizes to empty.
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			rd.rpos = end + 1
			return line, nil
		}
		if rd.end-rd.rpos > MaxBody {
			return nil, rd.discardUntilNLAndFail("line")
		}
		// Pull a sizeable chunk in one read, then re-scan for the newline.
		want := rd.end - rd.rpos + readChunk
		if want > MaxBody+1 {
			want = MaxBody + 1
		}
		if err := rd.readSome(want); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				if rd.end == rd.rpos {
					return nil, io.EOF
				}
				// Last line without a trailing newline: return it; the next
				// readLine call finds an empty buffer and yields real EOF.
				line := rd.buf[rd.rpos:rd.end]
				rd.rpos = rd.end
				return line, nil
			}
			return nil, err
		}
	}
}

// discardUntilNL consumes bytes up to and including the next newline (or EOF)
// without retaining them, then returns a FrameError.
func (rd *Reader) discardUntilNLAndFail(phase string) error {
	for {
		if idx := bytes.IndexByte(rd.buf[rd.rpos:rd.end], '\n'); idx >= 0 {
			rd.rpos += idx + 1
			break
		}
		rd.rpos = rd.end
		rd.buf = rd.buf[:0]
		rd.end = 0
		tmp := make([]byte, 32<<10)
		n, err := rd.r.Read(tmp)
		rd.stats.BytesIn += uint64(n)
		rd.offset += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	rd.stats.FrameErrors++
	rd.stats.Oversize++
	return &FrameError{Phase: phase, Reason: "line exceeds 64 MiB limit", Offset: rd.offset}
}

// ReadFrame returns the next complete message body. The returned slice aliases
// the reader's internal buffer and is only valid until the next ReadFrame call.
//
// A non-nil error is usually a *FrameError describing a skipped, recovered
// violation; the caller may call ReadFrame again. io.EOF means the underlying
// stream ended cleanly; io.ErrUnexpectedEOF means it ended mid-frame.
func (rd *Reader) ReadFrame() ([]byte, error) {
	if rd.dead {
		return nil, ErrStreamDead
	}
	if rd.mode == ModeUnknown {
		body, err := rd.detect()
		if err != nil || body != nil {
			return body, err
		}
	}
	if rd.mode == ModeLine {
		return rd.readLineFrame()
	}
	return rd.readCLFrame()
}

// detect decides the framing from the first meaningful bytes. It never commits
// on a fragment, so arbitrary read segmentation cannot force a wrong mode:
//
//   - A blank line closing a block of header lines with a usable
//     Content-Length commits Content-Length mode and returns that first body.
//   - A line that is a complete JSON document commits line framing.
//   - Anything else is a welcome banner: counted and logged, then discarded
//     (not buffered, so an unbounded banner cannot grow memory or wedge us).
func (rd *Reader) detect() ([]byte, error) {
	var acc [][]byte // header lines of the current candidate block
	for {
		line, err := rd.readLine()
		if err != nil {
			return nil, err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			// Blank line terminates a candidate header block.
			if len(acc) > 0 && allHeaderLines(acc) {
				block := copied(acc)
				length, ferr := parseHeaders(block, rd)
				acc = nil
				if ferr == nil && length >= 0 {
					rd.mode = ModeContentLength
					rd.stats.Mode = ModeContentLength
					rd.log.Debug("framing detected", "tool", rd.name, "mode", rd.mode)
					if err := rd.consumeCLBody(length); err != nil {
						return nil, err
					}
					return rd.buf[rd.rpos-length : rd.rpos], nil
				}
				// Conflicting duplicates are real violations: surface them.
				if ferr != nil && strings.Contains(ferr.Reason, "conflicting") {
					rd.stats.FrameErrors++
					rd.log.Warn("framing violation", "tool", rd.name, "err", ferr)
					return nil, ferr
				}
				// Non-numeric/missing length: the block was unparseable; treat
				// it as welcome noise and keep detecting the framing.
				rd.noteWelcomeOrError(nil, block)
				continue
			}
			acc = nil // blank line outside a header block: noise
			continue
		}
		// A complete JSON document settles line framing on the spot.
		if validateJSON(trimmed) == nil {
			rd.commitLineMode()
			rd.stats.Messages++
			// This JSON line is the first frame; hand it straight back.
			return append([]byte{}, trimmed...), nil
		}
		// Non-JSON line. Header-looking lines accumulate into a candidate
		// block; anything else is a welcome banner and is dropped.
		if isHeaderLine(trimmed) {
			acc = append(acc, append([]byte{}, trimmed...))
		} else {
			rd.stats.WelcomeLines++
			rd.log.Info("skipping non-JSON welcome line", "tool", rd.name,
				"line", string(truncate(trimmed, 200)))
		}
	}
}

func allHeaderLines(block [][]byte) bool {
	for _, l := range block {
		if !isHeaderLine(l) {
			return false
		}
	}
	return true
}

func copied(block [][]byte) [][]byte {
	out := make([][]byte, len(block))
	for i, l := range block {
		out[i] = append([]byte{}, l...)
	}
	return out
}

func (rd *Reader) noteWelcomeOrError(ferr *FrameError, block [][]byte) {
	if ferr != nil {
		rd.stats.FrameErrors++
		rd.log.Warn("framing violation during detection", "tool", rd.name, "err", ferr)
	}
	for _, h := range block {
		rd.stats.WelcomeLines++
		rd.log.Info("skipping non-JSON welcome line", "tool", rd.name, "line", string(truncate(h, 200)))
	}
}

func (rd *Reader) commitLineMode() {
	rd.mode = ModeLine
	rd.stats.Mode = ModeLine
	rd.log.Debug("framing detected", "tool", rd.name, "mode", rd.mode)
}

func isHeaderLine(line []byte) bool {
	// A real header is "field-name: value" where the field name is a bare
	// RFC 822 token (no quotes, braces or brackets). A JSON object's first
	// colon sits inside quotes/braces, so this rejects `{"id":1}` while
	// accepting `Content-Length: 12` and `content-type:application/json`.
	inStr := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if c == '"' {
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		if c == '{' || c == '}' || c == '[' || c == ']' {
			return false
		}
		if c == ':' {
			// Field name must be non-empty and contain only token characters.
			name := bytes.TrimSpace(line[:i])
			if len(name) == 0 {
				return false
			}
			for _, nc := range name {
				if nc <= 0x20 || nc == ':' {
					return false
				}
			}
			return true
		}
	}
	return false
}

// parseHeaders extracts Content-Length from a header block, tolerating any
// field-name case and CRLF/LF endings. Duplicate fields are counted; duplicate
// Content-Length must agree, otherwise the block is rejected.
func parseHeaders(block [][]byte, rd *Reader) (int, *FrameError) {
	seen := -1
	var ferr *FrameError
	dupes := 0
	for _, h := range block {
		colon := bytes.IndexByte(h, ':')
		name := strings.ToLower(string(bytes.TrimSpace(h[:colon])))
		if name != "content-length" {
			continue
		}
		val := strings.TrimSpace(string(h[colon+1:]))
		n, err := strconv.Atoi(val)
		if err != nil {
			ferr = &FrameError{Phase: "header", Reason: "Content-Length is not a number: " + val, Offset: rd.offset}
			continue
		}
		if seen >= 0 {
			dupes++
			if n != seen {
				ferr = &FrameError{Phase: "header", Reason: "conflicting duplicate Content-Length values", Offset: rd.offset}
				continue
			}
		}
		seen = n
	}
	rd.stats.DuplicateCL += uint64(dupes)
	if seen < 0 {
		if ferr == nil {
			ferr = &FrameError{Phase: "header", Reason: "missing Content-Length", Offset: rd.offset}
		}
		return 0, ferr
	}
	return seen, ferr
}

// consumeCLBody reads exactly length body bytes and enforces the size cap,
// validating the body as one JSON document.
func (rd *Reader) consumeCLBody(length int) error {
	if length < 0 {
		rd.stats.FrameErrors++
		return &FrameError{Phase: "header", Reason: "negative Content-Length", Offset: rd.offset}
	}
	if length > MaxBody {
		rd.stats.FrameErrors++
		rd.stats.Oversize++
		ferr := &FrameError{Phase: "header", Reason: fmt.Sprintf("Content-Length %d exceeds 64 MiB", length), Offset: rd.offset}
		rd.log.Warn("framing violation", "tool", rd.name, "err", ferr)
		if length > drainCeiling {
			rd.dead = true
			return errors.Join(ferr, ErrStreamDead)
		}
		if err := rd.discardBytes(length); err != nil {
			return err
		}
		return ferr
	}
	if err := rd.ensure(length); err != nil {
		rd.stats.FrameErrors++
		return &FrameError{Phase: "body", Reason: "truncated body: " + err.Error(), Offset: rd.offset}
	}
	body := rd.buf[rd.rpos : rd.rpos+length]
	rd.rpos += length
	if rd.skipBodyValidation {
		if length > 0 {
			rd.stats.Messages++
		}
		return nil
	}
	return rd.validateJSON(body)
}

func (rd *Reader) discardBytes(n int) error {
	remaining := n
	for remaining > 0 {
		avail := rd.end - rd.rpos
		if avail > 0 {
			take := avail
			if take > remaining {
				take = remaining
			}
			rd.rpos += take
			remaining -= take
			continue
		}
		tmp := make([]byte, 32<<10)
		want := min(len(tmp), remaining)
		got, err := io.ReadFull(rd.r, tmp[:want])
		rd.stats.BytesIn += uint64(got)
		rd.offset += got
		remaining -= got
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return &FrameError{Phase: "body", Reason: "stream ended while discarding oversize body", Offset: rd.offset}
			}
			return err
		}
	}
	return nil
}

// readCLFrame handles frames after detection committed Content-Length mode.
func (rd *Reader) readCLFrame() ([]byte, error) {
	var block [][]byte
	for {
		line, err := rd.readLine()
		if err != nil {
			return nil, err
		}
		t := bytes.TrimSpace(line)
		if len(t) == 0 {
			break
		}
		// Own a copy: header slices alias the working buffer, which the body
		// read will compact and overwrite before parseHeaders runs.
		block = append(block, append([]byte{}, t...))
		if !isHeaderLine(t) {
			rd.stats.FrameErrors++
			ferr := &FrameError{Phase: "header", Reason: "malformed header line; resyncing at blank line", Offset: rd.offset}
			rd.log.Warn("framing violation", "tool", rd.name, "err", ferr)
			for {
				l, err := rd.readLine()
				if err != nil {
					return nil, err
				}
				if len(bytes.TrimSpace(l)) == 0 {
					break
				}
			}
			return nil, ferr
		}
	}
	length, ferr := parseHeaders(block, rd)
	if ferr != nil {
		rd.stats.FrameErrors++
		rd.log.Warn("framing violation", "tool", rd.name, "err", ferr)
		return nil, ferr
	}
	if err := rd.consumeCLBody(length); err != nil {
		return nil, err
	}
	// Success: body sits in the buffer; return it.
	bodyEnd := rd.rpos
	return rd.buf[bodyEnd-length : bodyEnd], nil
}

// readLineFrame returns the next line-delimited frame, skipping blank lines,
// welcome lines (before the first frame) and reporting later non-JSON lines as
// recovered FrameErrors.
func (rd *Reader) readLineFrame() ([]byte, error) {
	for {
		line, err := rd.readLine()
		if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		frame, err := rd.classifyLine(line)
		if err != nil {
			return nil, err
		}
		if frame != nil {
			return frame, nil
		}
	}
}

// classifyLine validates one line as JSON. Invalid lines before the first
// frame are welcome noise; later ones are recovered FrameErrors.
func (rd *Reader) classifyLine(line []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(line)
	if rd.skipBodyValidation {
		// Delimiting only: the proxy validates content while classifying.
		rd.stats.Messages++
		return trimmed, nil
	}
	if err := validateJSON(trimmed); err != nil {
		if rd.stats.Messages == 0 {
			rd.stats.WelcomeLines++
			rd.log.Info("skipping non-JSON welcome line", "tool", rd.name, "line", string(truncate(trimmed, 200)))
			return nil, nil
		}
		rd.stats.FrameErrors++
		rd.log.Warn("framing violation", "tool", rd.name, "err", err)
		return nil, err
	}
	rd.stats.Messages++
	return trimmed, nil
}

func (rd *Reader) validateJSON(body []byte) error {
	if err := validateJSON(body); err != nil {
		if rd.stats.Messages == 0 {
			rd.stats.WelcomeLines++
			rd.log.Info("skipping non-JSON welcome body", "tool", rd.name, "err", err)
		} else {
			rd.stats.FrameErrors++
			rd.log.Warn("framing violation", "tool", rd.name, "err", err)
		}
		return err
	}
	rd.stats.Messages++
	return nil
}

func validateJSON(body []byte) error {
	return jsonlite.Valid(body)
}

func truncate(b []byte, n int) []byte {
	if len(b) <= n {
		return b
	}
	return b[:n]
}
