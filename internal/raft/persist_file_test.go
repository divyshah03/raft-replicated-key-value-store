package raft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func mustOpenFile(t *testing.T, dir string, opts FileOptions) *FilePersister {
	t.Helper()
	p, err := OpenFilePersister(dir, opts)
	if err != nil {
		t.Fatalf("OpenFilePersister: %v", err)
	}
	return p
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// ---- torn log tail ----

// A crash in the middle of an append leaves a damaged record at the end of the
// log. Recovery must keep everything before it and cut the damage off.
func TestFileTornTailIsDiscarded(t *testing.T) {
	const n = 10
	lastRecord := len(encodeEntry(mkEntries(n, 1, 1)[0]))

	cases := []struct {
		name         string
		damage       func(data []byte) []byte
		lastSurvives bool // damage that only adds bytes leaves the real last entry alone
	}{
		{"chopped mid-body", func(d []byte) []byte { return d[:len(d)-lastRecord/2-3] }, false},
		{"chopped mid-header", func(d []byte) []byte { return d[:len(d)-lastRecord+5] }, false},
		{"one byte short", func(d []byte) []byte { return d[:len(d)-1] }, false},
		{"flipped bit in last record", func(d []byte) []byte {
			d = append([]byte(nil), d...)
			d[len(d)-1] ^= 0x01
			return d
		}, false},
		{"garbage appended, bigger than a header", func(d []byte) []byte {
			return append(append([]byte(nil), d...), bytes.Repeat([]byte{0xAB}, 40)...)
		}, true},
		{"garbage appended, smaller than a header", func(d []byte) []byte {
			return append(append([]byte(nil), d...), 1, 2, 3)
		}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logPath := filepath.Join(dir, logFileName)
			p := mustOpenFile(t, dir, FileOptions{})
			mustAppend(t, p, mkEntries(1, n-1, 1)) // two batches, like real use
			mustAppend(t, p, mkEntries(n, 1, 1))
			mustClose(t, p)

			good := readFile(t, logPath)
			writeFile(t, logPath, tc.damage(good))

			p = mustOpenFile(t, dir, FileOptions{})
			defer p.Close()
			wantEntries := n - 1
			wantSize := len(good) - lastRecord
			if tc.lastSurvives {
				wantEntries, wantSize = n, len(good)
			}
			requireLog(t, p, mkEntries(1, wantEntries, 1))
			if got := len(readFile(t, logPath)); got != wantSize {
				t.Errorf("log file is %d bytes after recovery, want %d (damage removed)", got, wantSize)
			}

			// New appends land on a clean record boundary and survive a restart.
			next := uint64(wantEntries + 1)
			mustAppend(t, p, mkEntries(next, 2, 7))
			want := append(mkEntries(1, wantEntries, 1), mkEntries(next, 2, 7)...)
			requireLog(t, p, want)
			mustClose(t, p)

			p = mustOpenFile(t, dir, FileOptions{})
			defer p.Close()
			requireLog(t, p, want)
		})
	}
}

func TestFileLogShorterThanOneHeaderRecoversToEmpty(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, logFileName)
	writeFile(t, logPath, []byte{1, 2, 3, 4, 5})

	p := mustOpenFile(t, dir, FileOptions{})
	defer p.Close()
	requireLog(t, p, nil)
	if got := len(readFile(t, logPath)); got != 0 {
		t.Errorf("log file is %d bytes, want 0", got)
	}
	mustAppend(t, p, mkEntries(1, 1, 1))
	requireLog(t, p, mkEntries(1, 1, 1))
}

// ---- damage that a crash cannot explain ----

func TestFileCorruptionInTheMiddleIsAnError(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, logFileName)
	p := mustOpenFile(t, dir, FileOptions{})
	mustAppend(t, p, mkEntries(1, 10, 1))
	mustClose(t, p)

	data := readFile(t, logPath)
	// Flip a byte inside the third record's command.
	rec := len(encodeEntry(mkEntries(1, 1, 1)[0]))
	data[2*rec+recordHeaderSize] ^= 0xFF
	writeFile(t, logPath, data)

	if _, err := OpenFilePersister(dir, FileOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("OpenFilePersister error = %v, want ErrCorrupt", err)
	}
	// Refusing to open must not have "repaired" (shortened) the file.
	if !bytes.Equal(readFile(t, logPath), data) {
		t.Error("log file was modified even though recovery failed")
	}
}

func TestFileOutOfSequenceIndexIsAnError(t *testing.T) {
	cases := map[string][]Entry{
		"skips an index":   {{Index: 1, Term: 1}, {Index: 3, Term: 1}, {Index: 4, Term: 1}},
		"repeats an index": {{Index: 1, Term: 1}, {Index: 1, Term: 1}, {Index: 2, Term: 1}},
		"starts at 2":      {{Index: 2, Term: 1}, {Index: 3, Term: 1}},
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			var raw []byte
			for _, e := range entries {
				raw = append(raw, encodeEntry(e)...) // every checksum is valid
			}
			writeFile(t, filepath.Join(dir, logFileName), raw)
			if _, err := OpenFilePersister(dir, FileOptions{}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("OpenFilePersister error = %v, want ErrCorrupt", err)
			}
		})
	}
}

// ---- meta file ----

func TestFileStrayMetaTempFileIsIgnored(t *testing.T) {
	dir := t.TempDir()
	p := mustOpenFile(t, dir, FileOptions{})
	if err := p.SaveState(HardState{Term: 5, VotedFor: "b"}); err != nil {
		t.Fatal(err)
	}
	mustClose(t, p)

	// A crash after starting to write the next meta, but before the rename,
	// leaves a partial temp file behind. The old meta must still win.
	tmp := filepath.Join(dir, metaTmpFileName)
	writeFile(t, tmp, encodeMeta(HardState{Term: 6, VotedFor: "c"})[:7])

	p = mustOpenFile(t, dir, FileOptions{})
	defer p.Close()
	if st, _ := mustLoad(t, p); st != (HardState{Term: 5, VotedFor: "b"}) {
		t.Fatalf("state = %+v, want the previous complete meta {5 b}", st)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stray temp file was not cleaned up (stat error: %v)", err)
	}
}

func TestFileCorruptMetaIsAnError(t *testing.T) {
	good := encodeMeta(HardState{Term: 5, VotedFor: "node-b"})
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-1] ^= 0x01
	cases := map[string][]byte{
		"flipped bit":          flipped,
		"empty file":           {},
		"shorter than header":  good[:metaHeaderSize-1],
		"vote name cut short":  good[:len(good)-2],
		"extra trailing bytes": append(append([]byte(nil), good...), 0),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeFile(t, filepath.Join(dir, metaFileName), data)
			p := mustOpenFile(t, dir, FileOptions{})
			defer p.Close()
			// Silently falling back to term 0 could let a node vote twice in a
			// term it already voted in, so this must be loud.
			if _, _, err := p.Load(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Load error = %v, want ErrCorrupt", err)
			}
		})
	}
}

// ---- lifecycle ----

func TestFileClosedPersisterReturnsErrClosed(t *testing.T) {
	p := mustOpenFile(t, t.TempDir(), FileOptions{})
	mustClose(t, p)
	mustClose(t, p) // Close is idempotent

	if _, _, err := p.Load(); !errors.Is(err, ErrClosed) {
		t.Errorf("Load = %v, want ErrClosed", err)
	}
	if err := p.SaveState(HardState{Term: 1}); !errors.Is(err, ErrClosed) {
		t.Errorf("SaveState = %v, want ErrClosed", err)
	}
	if err := p.Append(mkEntries(1, 1, 1)); !errors.Is(err, ErrClosed) {
		t.Errorf("Append = %v, want ErrClosed", err)
	}
	if err := p.TruncateFrom(1); !errors.Is(err, ErrClosed) {
		t.Errorf("TruncateFrom = %v, want ErrClosed", err)
	}
}

// If a write fails, the persister must not believe the entries were saved.
func TestFileFailedAppendLeavesStateUnchanged(t *testing.T) {
	dir := t.TempDir()
	p := mustOpenFile(t, dir, FileOptions{})
	mustAppend(t, p, mkEntries(1, 3, 1))

	p.log.Close() // sabotage the file handle so the next write fails
	if err := p.Append(mkEntries(4, 2, 1)); err == nil {
		t.Fatal("Append on a broken file succeeded")
	}
	if len(p.offsets) != 3 {
		t.Errorf("persister thinks it has %d entries, want 3", len(p.offsets))
	}

	// What is on disk is still exactly the three good entries.
	p2 := mustOpenFile(t, dir, FileOptions{})
	defer p2.Close()
	requireLog(t, p2, mkEntries(1, 3, 1))
}
