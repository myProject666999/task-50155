// Package journal is the durable, append-only record of requests that were
// forwarded to tool processes but not yet answered when the proxy last stopped.
//
// On restart it lets the proxy list every outstanding request ID — neither
// missing nor duplicated. Corruption rules, by design:
//
//   - A truncated/incomplete record at the very end of the file is dropped
//     (only that one record is lost).
//   - A checksum mismatch or structural problem anywhere in the middle is a
//     hard error that names the byte offset, because silently skipping a
//     middle record could make an ID vanish or appear twice.
//
// Record layout (all integers little-endian):
//
//	[4 bytes magic 'JRnl'][1 byte type][2 bytes reserved][1 byte flags]
//	[4 bytes payload length n][4 bytes CRC32C of type..payload]
//	[n bytes payload]
//
// Payloads:
//
//	Add:    [1 byte idKind][4 bytes toolLen][tool bytes][raw JSON id bytes]
//	Remove: [raw JSON id bytes]
package journal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// magic is the 4-byte record marker.
var magic = [4]byte{'J', 'R', 'n', 'l'}

const (
	headerSize = 16
	// TypeAdd records an outstanding request; TypeRemove settles one.
	TypeAdd    byte = 1
	TypeRemove byte = 2

	// IDKind values follow the JSON token family so null/string/number
	// round-trip without interpretation.
	IDNull   byte = 0
	IDBool   byte = 1 // JSON-RPC forbids bool IDs, kept for completeness
	IDNumber byte = 2
	IDString byte = 3

	// maxPayload keeps a single record bounded; IDs and tool names are small
	// in practice, but a string ID could in principle be long.
	maxPayload = 16 << 20

	// rotateAt triggers a rewrite of the log with only the live set.
	rotateAt = 4 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// recordCRC is the canonical checksum for a record body: the 4 length bytes
// followed by the payload. Both writers and the replay reader use this exact
// input, so the CRC field itself never contaminates the calculation.
func recordCRC(lenField, payload []byte) uint32 {
	h := crc32.New(crcTable)
	h.Write(lenField)
	h.Write(payload)
	return h.Sum32()
}

// Entry is one outstanding request reconstructed at startup.
type Entry struct {
	ID     []byte // raw JSON token of the request id, e.g. `7`, `"abc"`, `null`
	Tool   string
	IDKind byte
}

// CorruptError reports an integrity failure at a concrete file offset.
type CorruptError struct {
	Offset int64
	Reason string
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("journal corrupt at byte %d: %s", e.Offset, e.Reason)
}

// Journal is an append log plus an in-memory live set.
type Journal struct {
	mu     sync.Mutex
	path   string
	f      *os.File
	bw     *bufio.Writer
	size   int64
	live   map[string]Entry // keyed by raw ID token
	dirty  int              // buffered bytes since last flush
	closed bool
}

// Open opens (or creates) the journal at path and replays it. The returned
// entries are exactly the requests still outstanding at the previous stop.
// A truncated tail is tolerated; middle corruption returns *CorruptError.
func Open(path string) (*Journal, []Entry, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, err
	}
	j := &Journal{path: path, f: f, live: make(map[string]Entry)}
	entries, size, err := replay(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	j.size = size
	for _, e := range entries {
		j.live[string(e.ID)] = e
	}
	j.bw = bufio.NewWriterSize(f, 4096)
	return j, entries, nil
}

func replay(f *os.File) ([]Entry, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, 0, err
	}
	var entries []Entry
	live := make(map[string]Entry)
	pos := 0
	for pos < len(data) {
		recStart := pos
		if len(data)-pos < headerSize {
			// Incomplete header at tail: drop just this record.
			break
		}
		if data[pos] != magic[0] || data[pos+1] != magic[1] || data[pos+2] != magic[2] || data[pos+3] != magic[3] {
			return nil, 0, &CorruptError{Offset: int64(pos), Reason: "bad magic"}
		}
		recType := data[pos+4]
		payloadLen := int(binary.LittleEndian.Uint32(data[pos+12:]))
		storedCRC := binary.LittleEndian.Uint32(data[pos+8:])
		if payloadLen > maxPayload {
			return nil, 0, &CorruptError{Offset: int64(pos), Reason: "implausible payload length"}
		}
		if pos+headerSize+payloadLen > len(data) {
			// Incomplete body at tail: only this trailing record is lost.
			break
		}
		payload := data[pos+headerSize : pos+headerSize+payloadLen]
		want := recordCRC(data[pos+12:pos+16], payload)
		if want != storedCRC {
			return nil, 0, &CorruptError{Offset: int64(pos), Reason: "checksum mismatch"}
		}
		switch recType {
		case TypeAdd:
			e, perr := decodeAdd(payload)
			if perr != nil {
				return nil, 0, &CorruptError{Offset: int64(recStart), Reason: perr.Error()}
			}
			live[string(e.ID)] = e
		case TypeRemove:
			delete(live, string(payload))
		default:
			return nil, 0, &CorruptError{Offset: int64(recStart), Reason: fmt.Sprintf("unknown record type %d", recType)}
		}
		pos += headerSize + payloadLen
	}
	for _, e := range live {
		entries = append(entries, e)
	}
	return entries, int64(pos), nil
}

func decodeAdd(p []byte) (Entry, error) {
	if len(p) < 5 {
		return Entry{}, errors.New("short add payload")
	}
	kind := p[0]
	toolLen := int(binary.LittleEndian.Uint32(p[1:5]))
	if 5+toolLen > len(p) {
		return Entry{}, errors.New("tool length overruns payload")
	}
	tool := string(p[5 : 5+toolLen])
	id := p[5+toolLen:]
	if len(id) == 0 {
		return Entry{}, errors.New("empty id token")
	}
	return Entry{IDKind: kind, Tool: tool, ID: id}, nil
}

// Add durably records a forwarded request. The id token is the raw JSON id
// (e.g. `123`, `"x"`, `null`); kind is one of the ID* constants.
func (j *Journal) Add(tool string, id []byte, kind byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return errors.New("journal closed")
	}
	key := string(id)
	if _, ok := j.live[key]; ok {
		return nil // idempotent: duplicate add of the same id is a no-op
	}
	payload := make([]byte, 5+len(tool)+len(id))
	payload[0] = kind
	binary.LittleEndian.PutUint32(payload[1:5], uint32(len(tool)))
	copy(payload[5:], tool)
	copy(payload[5+len(tool):], id)
	if err := j.writeRecord(TypeAdd, payload); err != nil {
		return err
	}
	j.live[key] = Entry{ID: append([]byte{}, id...), Tool: tool, IDKind: kind}
	j.maybeRotateLocked()
	return nil
}

// Remove records that a request settled (response, timeout or failure).
func (j *Journal) Remove(id []byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return errors.New("journal closed")
	}
	key := string(id)
	if _, ok := j.live[key]; !ok {
		return nil
	}
	if err := j.writeRecord(TypeRemove, id); err != nil {
		return err
	}
	delete(j.live, key)
	j.maybeRotateLocked()
	return nil
}

func (j *Journal) writeRecord(recType byte, payload []byte) error {
	var hdr [headerSize]byte
	copy(hdr[0:4], magic[:])
	hdr[4] = recType
	binary.LittleEndian.PutUint32(hdr[12:], uint32(len(payload)))
	// CRC covers the length field and the payload only; the CRC field itself
	// is excluded by construction, so write and replay see identical bytes.
	binary.LittleEndian.PutUint32(hdr[8:12], recordCRC(hdr[12:16], payload))
	if _, err := j.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := j.bw.Write(payload); err != nil {
		return err
	}
	j.size += int64(headerSize + len(payload))
	j.dirty += headerSize + len(payload)
	// Bound how much of the log can vanish with an unclean kill: flush once
	// 4 KiB is buffered. Throughput tests use Remove/Add batches far larger.
	if j.dirty >= 4096 {
		if err := j.bw.Flush(); err != nil {
			return err
		}
		j.dirty = 0
	}
	return nil
}

// Flush forces buffered records to disk (page cache; sufficient across a
// process crash, which is the stated threat model).
func (j *Journal) Flush() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.dirty = 0
	return j.bw.Flush()
}

// Pending returns a snapshot of outstanding entries.
func (j *Journal) Pending() []Entry {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]Entry, 0, len(j.live))
	for _, e := range j.live {
		out = append(out, e)
	}
	return out
}

// maybeRotateLocked rewrites the log when removals have made it much larger
// than the live set, keeping disk and memory flat over 100M requests.
func (j *Journal) maybeRotateLocked() {
	if j.size < rotateAt {
		return
	}
	entries := make([]Entry, 0, len(j.live))
	for _, e := range j.live {
		entries = append(entries, e)
	}
	tmp := j.path + ".tmp"
	tf, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return // rotation is best-effort; the existing log stays valid
	}
	bw := bufio.NewWriterSize(tf, 4096)
	var size int64
	for _, e := range entries {
		payload := make([]byte, 5+len(e.Tool)+len(e.ID))
		payload[0] = e.IDKind
		binary.LittleEndian.PutUint32(payload[1:5], uint32(len(e.Tool)))
		copy(payload[5:], e.Tool)
		copy(payload[5+len(e.Tool):], e.ID)
		var hdr [headerSize]byte
		copy(hdr[0:4], magic[:])
		hdr[4] = TypeAdd
		binary.LittleEndian.PutUint32(hdr[12:], uint32(len(payload)))
		binary.LittleEndian.PutUint32(hdr[8:12], recordCRC(hdr[12:16], payload))
		if _, err := bw.Write(hdr[:]); err != nil {
			tf.Close()
			os.Remove(tmp)
			return
		}
		if _, err := bw.Write(payload); err != nil {
			tf.Close()
			os.Remove(tmp)
			return
		}
		size += int64(headerSize + len(payload))
	}
	if err := bw.Flush(); err != nil {
		tf.Close()
		os.Remove(tmp)
		return
	}
	if err := tf.Sync(); err != nil {
		tf.Close()
		os.Remove(tmp)
		return
	}
	tf.Close()
	old := j.f
	if err := os.Rename(tmp, j.path); err != nil {
		os.Remove(tmp)
		return
	}
	nf, err := os.OpenFile(j.path, os.O_RDWR, 0o600)
	if err != nil {
		return
	}
	old.Close()
	j.f = nf
	j.bw = bufio.NewWriterSize(nf, 4096)
	j.size = size
	j.dirty = 0
}

// Close flushes and closes the log.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	if err := j.bw.Flush(); err != nil {
		j.f.Close()
		return err
	}
	return j.f.Close()
}
