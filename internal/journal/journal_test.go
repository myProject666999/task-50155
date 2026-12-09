package journal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func openTemp(t *testing.T) (*Journal, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.bin")
	j, _, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return j, path
}

func reopen(t *testing.T, path string) (*Journal, []Entry) {
	t.Helper()
	j, entries, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	return j, entries
}

func TestAddRemoveRoundTrip(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("calc", []byte("1"), IDNumber))
	must(t, j.Add("calc", []byte("2"), IDNumber))
	must(t, j.Add("db", []byte(`"abc"`), IDString))
	must(t, j.Add("db", []byte("null"), IDNull))
	must(t, j.Close())

	_, entries := reopen(t, path)
	if len(entries) != 4 {
		t.Fatalf("entries = %d, want 4", len(entries))
	}
	got := map[string]string{}
	for _, e := range entries {
		got[string(e.ID)] = e.Tool
	}
	if got["1"] != "calc" || got[`"abc"`] != "db" || got["null"] != "db" {
		t.Fatalf("unexpected entries: %v", got)
	}
}

func TestRemoveSettles(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("calc", []byte("7"), IDNumber))
	must(t, j.Add("calc", []byte("8"), IDNumber))
	must(t, j.Remove([]byte("7")))
	must(t, j.Close())

	_, entries := reopen(t, path)
	if len(entries) != 1 || string(entries[0].ID) != "8" {
		t.Fatalf("entries = %v", entries)
	}
}

func TestIdempotentOps(t *testing.T) {
	j, _ := openTemp(t)
	must(t, j.Add("t", []byte("1"), IDNumber))
	must(t, j.Add("t", []byte("1"), IDNumber)) // duplicate add: no-op
	must(t, j.Remove([]byte("1")))
	must(t, j.Remove([]byte("1"))) // duplicate remove: no-op
	if n := len(j.Pending()); n != 0 {
		t.Fatalf("pending = %d, want 0", n)
	}
}

func TestTruncatedTailDropsOneRecord(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("a", []byte("1"), IDNumber))
	must(t, j.Add("a", []byte("2"), IDNumber))
	must(t, j.Add("a", []byte("3"), IDNumber))
	must(t, j.Flush())

	info, _ := os.Stat(path)
	full := info.Size()
	// Truncate inside the final record: it is dropped, earlier records survive.
	for _, cut := range []int64{full - 1, full - 3, full - 8} {
		if err := os.Truncate(path, cut); err != nil {
			t.Fatal(err)
		}
		_, entries, err := Open(path)
		if err != nil {
			t.Fatalf("truncation to %d should be tolerated: %v", cut, err)
		}
		if len(entries) != 2 {
			t.Fatalf("cut=%d entries=%d, want 2", cut, len(entries))
		}
	}
}

func TestTruncatedHeader(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("a", []byte("1"), IDNumber))
	must(t, j.Flush())
	must(t, j.Add("a", []byte("2"), IDNumber))
	must(t, j.Flush())

	info, _ := os.Stat(path)
	// Cut the last record's 16-byte header in half.
	if err := os.Truncate(path, info.Size()-headerSize/2); err != nil {
		t.Fatal(err)
	}
	_, entries, err := Open(path)
	if err != nil {
		t.Fatalf("partial header should be dropped: %v", err)
	}
	if len(entries) != 1 || string(entries[0].ID) != "1" {
		t.Fatalf("entries = %v", entries)
	}
}

func TestMiddleCorruptionReportsOffset(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("a", []byte("1"), IDNumber))
	firstSize := fileSize(t, path)
	must(t, j.Add("a", []byte("2"), IDNumber))
	must(t, j.Flush())

	// Flip a payload byte in the FIRST record: must be a hard, positioned error.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[firstSize+headerSize] ^= 0xFF
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err = Open(path)
	var ce *CorruptError
	if !errors.As(err, &ce) {
		t.Fatalf("want *CorruptError, got %v", err)
	}
	if ce.Offset != 0 {
		t.Fatalf("corrupt offset = %d, want 0", ce.Offset)
	}
}

func TestBadMagicInMiddle(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("a", []byte("1"), IDNumber))
	firstSize := fileSize(t, path)
	must(t, j.Add("a", []byte("2"), IDNumber))
	must(t, j.Flush())

	data, _ := os.ReadFile(path)
	data[firstSize] = 'X' // corrupt magic of the second record
	os.WriteFile(path, data, 0o600)

	_, _, err := Open(path)
	var ce *CorruptError
	if !errors.As(err, &ce) {
		t.Fatalf("want *CorruptError, got %v", err)
	}
	if ce.Offset != firstSize {
		t.Fatalf("offset = %d, want %d", ce.Offset, firstSize)
	}
}

func TestUnknownRecordType(t *testing.T) {
	j, path := openTemp(t)
	must(t, j.Add("a", []byte("1"), IDNumber))
	firstSize := fileSize(t, path)
	must(t, j.Flush())
	data, _ := os.ReadFile(path)
	data[firstSize+4] = 99 // unknown record type, valid CRC region changed
	// Recompute is intentionally skipped: a bad type with stale CRC may report
	// either checksum or type; both must be CorruptError.
	os.WriteFile(path, data, 0o600)
	_, _, err := Open(path)
	if _, ok := err.(*CorruptError); !ok {
		t.Fatalf("want *CorruptError, got %v", err)
	}
}

func TestHugeIntegerIDPreserved(t *testing.T) {
	j, path := openTemp(t)
	big := []byte("999999999999999999999999999999999999")
	must(t, j.Add("t", big, IDNumber))
	must(t, j.Close())
	_, entries := reopen(t, path)
	if len(entries) != 1 || string(entries[0].ID) != string(big) {
		t.Fatalf("big id not preserved: %v", entries)
	}
}

func TestRotationKeepsLiveSet(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "j.bin")
	j, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	// Add many entries and remove most, crossing the rotation threshold.
	for i := 0; i < 20000; i++ {
		id := []byte("id-" + itoaTest(i))
		must(t, j.Add("t", id, IDString))
		if i%2 == 0 {
			must(t, j.Remove(id))
		}
	}
	must(t, j.Flush())
	liveBefore := len(j.Pending())
	j.Close()

	j2, entries := reopen(t, path)
	defer j2.Close()
	if len(entries) != liveBefore {
		t.Fatalf("after rotation: entries=%d want %d", len(entries), liveBefore)
	}
	if len(entries) == 0 {
		t.Fatal("expected some live entries")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
